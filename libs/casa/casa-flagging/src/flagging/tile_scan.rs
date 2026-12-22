// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared ascending-row packed tile-scan helpers for `rflag` and `tfcrop`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use casa_core::cancellation::Cancellation;
use casa_core::{ArrayValue, Complex32, ScalarValue};
use casa_ms::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources,
};
use casa_tables::{PackedBoolBits2D, Table, TileReadSession};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use rayon::prelude::*;

use super::autoflag_stream::{WRITE_FLAG_BATCH_ROWS, merge_autoflag_changes};
use super::clip_columns::PackedVisColumns;
use super::{
    ChangeSet, ChannelSelection, FLAG_COLUMN, FLAG_ROW_COLUMN, FlaggingError, check_cancelled,
    display_ms_path, load_bool_cells, start_flag_mutation, write_touched_flag_updates,
};

/// Contiguous ascending row block size floor for sequential packed tile scans.
pub(super) const TILE_SCAN_BLOCK_ROWS: usize = 8_192;
const TILE_SCAN_TARGET_BYTES: usize = 64 * 1024 * 1024;
const TILE_SCAN_MAX_ROWS: usize = 65_536;

/// Choose an ascending-row block size near ~64 MiB of `(data + flag)` bytes
/// within `[TILE_SCAN_BLOCK_ROWS, TILE_SCAN_MAX_ROWS]` so low-channel datasets
/// avoid excessive block barriers and high-channel datasets stay memory-bounded.
pub(super) fn adaptive_tile_scan_block_rows(
    n_corr: usize,
    n_chan: usize,
    has_subtract: bool,
) -> usize {
    let elem_bytes = size_of::<Complex32>() * (1 + usize::from(has_subtract)) + size_of::<bool>();
    let row_bytes = n_corr
        .saturating_mul(n_chan)
        .saturating_mul(elem_bytes)
        .max(1);
    (TILE_SCAN_TARGET_BYTES / row_bytes).clamp(TILE_SCAN_BLOCK_ROWS, TILE_SCAN_MAX_ROWS)
}

/// Choose a flag-only scan chunk size near ~32 MiB of unpacked `bool` cells
/// within `[TILE_SCAN_BLOCK_ROWS, 131_072]`.
pub(super) fn adaptive_flag_scan_block_rows(n_corr: usize, n_chan: usize) -> usize {
    let row_bytes = n_corr.saturating_mul(n_chan).max(1);
    ((32 * 1024 * 1024) / row_bytes).clamp(TILE_SCAN_BLOCK_ROWS, 131_072)
}

/// Choose a 1-bit packed flag scan chunk size near ~32 MiB of packed bytes
/// (256 MiB of logical flags) within `[TILE_SCAN_BLOCK_ROWS, 262_144]`.
pub(super) fn adaptive_flag_bits_scan_block_rows(n_corr: usize, n_chan: usize) -> usize {
    let row_bytes = n_corr.saturating_mul(n_chan).div_ceil(8).max(1);
    ((32 * 1024 * 1024) / row_bytes).clamp(TILE_SCAN_BLOCK_ROWS, 262_144)
}

/// Count `true` entries in a `bool` slice using word-level byte summation.
#[inline]
pub(super) fn count_true_bools(flags: &[bool]) -> usize {
    let (chunks, rem) = flags.as_chunks::<8>();
    let mut total = 0usize;
    let mut group_idx = 0usize;
    while group_idx < chunks.len() {
        let end = (group_idx + 255).min(chunks.len());
        let mut acc = 0u64;
        for c in &chunks[group_idx..end] {
            acc += u64::from_ne_bytes([
                u8::from(c[0]),
                u8::from(c[1]),
                u8::from(c[2]),
                u8::from(c[3]),
                u8::from(c[4]),
                u8::from(c[5]),
                u8::from(c[6]),
                u8::from(c[7]),
            ]);
        }
        total += acc.to_ne_bytes().iter().map(|&b| b as usize).sum::<usize>();
        group_idx = end;
    }
    total + rem.iter().filter(|&&v| v).count()
}

/// One row read scheduled in ascending MS row order.
#[derive(Clone, Copy)]
pub(super) struct ScanEvent {
    pub(super) ms_row: usize,
    pub(super) group_id: usize,
    pub(super) time_slot: usize,
}

/// Backing storage for a packed `[corr, chan, row]` flag block: 1-bit packed
/// (`PackedBoolBits2D`) on byte-aligned `TiledShapeStMan` tables (8× less RAM)
/// or unpacked `ArrayD<bool>` fallback.
pub(super) enum FlagStorage {
    Bits(PackedBoolBits2D),
    Bool(ArrayD<bool>),
}

impl FlagStorage {
    fn shape(&self) -> [usize; 3] {
        match self {
            Self::Bits(bits) => bits.shape(),
            Self::Bool(arr) => {
                let s = arr.shape();
                [s[0], s[1], s[2]]
            }
        }
    }

    fn view(&self) -> FlagView<'_> {
        match self {
            Self::Bits(bits) => FlagView::Bits(bits),
            Self::Bool(arr) => FlagView::Bool(arr.as_slice_memory_order().expect("checked layout")),
        }
    }
}

#[derive(Clone, Copy)]
enum FlagView<'a> {
    Bits(&'a PackedBoolBits2D),
    Bool(&'a [bool]),
}

/// Packed `[corr, chan, row]` Fortran-order block of `Complex32` visibilities and flags.
pub(super) struct PackedBlock<'a> {
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    data: &'a [Complex32],
    flags: FlagView<'a>,
}

impl<'a> PackedBlock<'a> {
    #[inline]
    pub(super) fn vis(&self, row_slot: usize, corr: usize, chan: usize) -> Complex32 {
        self.data[(row_slot * self.n_chan + chan) * self.n_corr + corr]
    }

    #[inline]
    pub(super) fn flag(&self, row_slot: usize, corr: usize, chan: usize) -> bool {
        match self.flags {
            FlagView::Bits(bits) => bits.is_flagged(row_slot, corr, chan),
            FlagView::Bool(slice) => slice[(row_slot * self.n_chan + chan) * self.n_corr + corr],
        }
    }

    #[inline]
    pub(super) fn count_row_flags(&self, row_slot: usize) -> usize {
        match self.flags {
            FlagView::Bits(bits) => bits.count_row_ones(row_slot),
            FlagView::Bool(slice) => {
                let len = self.n_corr * self.n_chan;
                let base = row_slot * len;
                count_true_bools(&slice[base..base + len])
            }
        }
    }

    /// Borrow row `row_slot`'s visibility slice and L1-hot unpacked boolean
    /// flag slice (expanding 1-bit rows into `scratch` via LUT; borrowing
    /// directly when already backed by `ArrayD<bool>`).
    #[inline]
    pub(super) fn row_data_and_flags_into<'b>(
        &'b self,
        row_slot: usize,
        scratch: &'b mut Vec<bool>,
    ) -> (&'a [Complex32], &'b [bool]) {
        let len = self.n_corr * self.n_chan;
        let base = row_slot * len;
        let data = &self.data[base..base + len];
        let flags: &'b [bool] = match self.flags {
            FlagView::Bits(bits) => {
                scratch.resize(len, false);
                bits.unpack_row_into(row_slot, &mut scratch[..len]);
                &scratch[..len]
            }
            FlagView::Bool(slice) => &slice[base..base + len],
        };
        (data, flags)
    }
}

/// Owned buffers backing a [`PackedBlock`].
pub(super) struct PackedBlockBuffers {
    data: ArrayD<Complex32>,
    flags: FlagStorage,
}

impl PackedBlockBuffers {
    /// Attempt to read `rows` in packed Fortran order `[n_corr, n_chan, n_rows]`.
    /// When `cols.subtract` is set, reads the model column via packed uncached I/O
    /// and computes `primary - model` in place alongside reading `FLAG` (1-bit
    /// packed via `flag_session` when eligible, else `ArrayD<bool>`).
    /// Returns `Ok(None)` when the layout is unsupported, non-`Complex32`, mixed-shape,
    /// or has pending table edits, signaling the caller to fall back cleanly.
    pub(super) fn read(
        table: &Table,
        cols: PackedVisColumns,
        rows: &[usize],
        path: &str,
        flag_session: &mut TileReadSession,
    ) -> Result<Option<Self>, FlaggingError> {
        let fail = |reason: String| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason,
        };
        let read_col = |name: &str| -> Result<Option<ArrayValue>, FlaggingError> {
            table
                .column_accessor(name)
                .and_then(|acc| acc.packed_2d_cells_uncached(rows))
                .map_err(|e| fail(format!("read packed {name}: {e}")))
        };
        let (data_res, model_res, flag_res) = if rows.len() >= 128 {
            std::thread::scope(|s| {
                let h_model = cols
                    .subtract
                    .map(|sub_col| s.spawn(move || read_col(sub_col)));
                let h_flag =
                    s.spawn(|| read_flag_storage_with_session(table, rows, path, flag_session));
                let data_res = read_col(cols.primary);
                let model_res = h_model.map(|h| h.join().expect("packed model reader thread"));
                let flag_res = h_flag.join().expect("packed flag reader thread");
                (data_res, model_res, flag_res)
            })
        } else {
            (
                read_col(cols.primary),
                cols.subtract.map(read_col),
                read_flag_storage_with_session(table, rows, path, flag_session),
            )
        };
        let Some(ArrayValue::Complex32(mut data)) = data_res? else {
            return Ok(None);
        };
        if data.ndim() != 3 || data.shape()[2] != rows.len() {
            return Ok(None);
        }
        let n_corr = data.shape()[0];
        let n_chan = data.shape()[1];
        let expected_strides = [1isize, n_corr as isize, (n_corr * n_chan) as isize];
        if data.strides() != expected_strides || data.as_slice_memory_order().is_none() {
            return Ok(None);
        }
        if let Some(model_res) = model_res {
            let Some(ArrayValue::Complex32(model)) = model_res? else {
                return Ok(None);
            };
            if model.shape() != data.shape() || model.strides() != expected_strides {
                return Ok(None);
            }
            let (Some(d_slice), Some(m_slice)) = (
                data.as_slice_memory_order_mut(),
                model.as_slice_memory_order(),
            ) else {
                return Ok(None);
            };
            if d_slice.len() >= 65_536 {
                d_slice
                    .par_chunks_mut(16_384)
                    .zip(m_slice.par_chunks(16_384))
                    .for_each(|(dc, mc)| {
                        for (d, &m) in dc.iter_mut().zip(mc) {
                            *d -= m;
                        }
                    });
            } else {
                for (d, &m) in d_slice.iter_mut().zip(m_slice) {
                    *d -= m;
                }
            }
        }
        let Some(flags) = flag_res? else {
            return Ok(None);
        };
        if flags.shape() != data.shape() {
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
            flags: self.flags.view(),
        }
    }
}

/// Probe whether `cols` and `FLAG` on `probe_row` support packed `Complex32` tile scans.
pub(super) fn probe_packed_complex32(
    ms: &MeasurementSet,
    cols: PackedVisColumns,
    probe_row: usize,
    path: &str,
) -> Result<bool, FlaggingError> {
    let mut session = TileReadSession::new();
    Ok(
        PackedBlockBuffers::read(ms.main_table(), cols, &[probe_row], path, &mut session)?
            .is_some(),
    )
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

    #[inline]
    pub(super) fn count_ones(&self) -> usize {
        self.words.iter().map(|w| w.count_ones() as usize).sum()
    }

    #[inline]
    fn word_at(&self, bit_start: usize, bit_len: usize) -> u64 {
        let word_idx = bit_start >> 6;
        let shift = bit_start & 63;
        let mut w = self.words[word_idx] >> shift;
        if shift != 0 && bit_len > 64 - shift {
            w |= self.words[word_idx + 1] << (64 - shift);
        }
        if bit_len < 64 {
            w &= (1u64 << bit_len) - 1;
        }
        w
    }

    /// Copy `len` bits starting at `start_bit` into `dst` (bit 0..len), masking tail bits.
    pub(super) fn copy_range_to(&self, start_bit: usize, len: usize, dst: &mut [u64]) {
        let n_words = len.div_ceil(64);
        let mut rem = len;
        for (i, slot) in dst[..n_words].iter_mut().enumerate() {
            let take = rem.min(64);
            *slot = self.word_at(start_bit + i * 64, take);
            rem -= take;
        }
    }

    /// Write `self[start_bit..start_bit+len] | other[start_bit..start_bit+len]` into `dst`.
    pub(super) fn copy_range_or_to(
        &self,
        other: &Self,
        start_bit: usize,
        len: usize,
        dst: &mut [u64],
    ) {
        let n_words = len.div_ceil(64);
        let mut rem = len;
        for (i, slot) in dst[..n_words].iter_mut().enumerate() {
            let take = rem.min(64);
            let off = start_bit + i * 64;
            *slot = self.word_at(off, take) | other.word_at(off, take);
            rem -= take;
        }
    }

    /// Bitwise OR `src[0..len]` into `self[start_bit..start_bit+len]`.
    pub(super) fn or_range_from(&mut self, start_bit: usize, len: usize, src: &[u64]) {
        let n_words = len.div_ceil(64);
        let mut rem = len;
        for (i, &raw) in src[..n_words].iter().enumerate() {
            let take = rem.min(64);
            let w = if take < 64 {
                raw & ((1u64 << take) - 1)
            } else {
                raw
            };
            let off = start_bit + i * 64;
            let word_idx = off >> 6;
            let shift = off & 63;
            self.words[word_idx] |= w << shift;
            if shift != 0 && take > 64 - shift {
                self.words[word_idx + 1] |= w >> (64 - shift);
            }
            rem -= take;
        }
    }
}

#[inline]
fn fill_all_ones_masked(dst: &mut [u64], bit_len: usize) {
    let n_words = bit_len.div_ceil(64);
    if n_words == 0 {
        return;
    }
    dst[..n_words].fill(!0u64);
    let tail = bit_len & 63;
    if tail != 0 {
        dst[n_words - 1] = (1u64 << tail) - 1;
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
    extend_bitpacked_with_thresholds(
        n_times,
        n_corr,
        n_chan,
        active_corrs,
        selected_chans,
        restrict_corrs,
        80.0,
        50.0,
        true,
        orig,
        modified,
    );
}

/// Word-level `u64` extension helper parameterized by `(growfreq, growtime, extendpols)`.
/// When `!extendpols`, updates each correlation plane independently.
#[allow(clippy::too_many_arguments)]
pub(super) fn extend_bitpacked_with_thresholds(
    n_times: usize,
    n_corr: usize,
    n_chan: usize,
    active_corrs: &[usize],
    selected_chans: Option<&[usize]>,
    restrict_corrs: Option<&[usize]>,
    growfreq: f64,
    growtime: f64,
    extendpols: bool,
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
    let chan_words = n_chan.div_ceil(64);
    let mut row_counts = vec![0usize; n_times * nc_cnt];
    let mut chan_counts = vec![0usize; nc_cnt * n_chan];
    let mut orig_or_mod = vec![0u64; n_times * nc_cnt * chan_words];

    for t in 0..n_times {
        let base = t * row_stride;
        for (ci, &c) in count_corrs.iter().enumerate() {
            let o_start = (t * nc_cnt + ci) * chan_words;
            let row_words = &mut orig_or_mod[o_start..o_start + chan_words];
            orig.copy_range_or_to(modified, base + c * n_chan, n_chan, row_words);
            let mut rsum = 0usize;
            let c_counts = &mut chan_counts[ci * n_chan..(ci + 1) * n_chan];
            for (wi, &w0) in row_words.iter().enumerate() {
                rsum += w0.count_ones() as usize;
                let mut w = w0;
                let k_base = wi * 64;
                while w != 0 {
                    let b = w.trailing_zeros() as usize;
                    c_counts[k_base + b] += 1;
                    w &= w - 1;
                }
            }
            row_counts[t * nc_cnt + ci] = rsum;
        }
    }

    let row_hit: Vec<bool> = row_counts
        .iter()
        .map(|&f| growfreq > 0.0 && 100.0 * f as f64 / n_chan as f64 >= growfreq)
        .collect();
    let mut chan_hit_words = vec![0u64; nc_cnt * chan_words];
    if growtime > 0.0 {
        for ci in 0..nc_cnt {
            let c_counts = &chan_counts[ci * n_chan..(ci + 1) * n_chan];
            let hit_words = &mut chan_hit_words[ci * chan_words..(ci + 1) * chan_words];
            for (k, &f) in c_counts.iter().enumerate() {
                if 100.0 * f as f64 / n_times as f64 >= growtime {
                    hit_words[k >> 6] |= 1u64 << (k & 63);
                }
            }
        }
    }

    let write_corrs = restrict_corrs.unwrap_or(active_corrs);
    if !extendpols {
        let mut all_ones = vec![0u64; chan_words];
        fill_all_ones_masked(&mut all_ones, n_chan);
        let mut merged = vec![0u64; chan_words];
        for t in 0..n_times {
            let base = t * row_stride;
            for (ci, &c) in count_corrs.iter().enumerate() {
                if !write_corrs.contains(&c) {
                    continue;
                }
                let o_start = (t * nc_cnt + ci) * chan_words;
                let o_words = &orig_or_mod[o_start..o_start + chan_words];
                let hit_words = &chan_hit_words[ci * chan_words..(ci + 1) * chan_words];
                if row_hit[t * nc_cnt + ci] {
                    modified.or_range_from(base + c * n_chan, n_chan, &all_ones);
                } else {
                    for ((dst, &a), &b) in merged.iter_mut().zip(o_words).zip(hit_words) {
                        *dst = a | b;
                    }
                    modified.or_range_from(base + c * n_chan, n_chan, &merged);
                }
            }
        }
        return;
    }

    let mut pol_any = vec![0u64; n_times * chan_words];
    for t in 0..n_times {
        let p_words = &mut pol_any[t * chan_words..(t + 1) * chan_words];
        for ci in 0..nc_cnt {
            if row_hit[t * nc_cnt + ci] {
                fill_all_ones_masked(p_words, n_chan);
                break;
            }
            let c_hits = &chan_hit_words[ci * chan_words..(ci + 1) * chan_words];
            let o_start = (t * nc_cnt + ci) * chan_words;
            let o_words = &orig_or_mod[o_start..o_start + chan_words];
            for ((dst, &o), &h) in p_words.iter_mut().zip(o_words).zip(c_hits) {
                *dst |= o | h;
            }
        }
    }

    for t in 0..n_times {
        let base = t * row_stride;
        let p_words = &pol_any[t * chan_words..(t + 1) * chan_words];
        for &c in write_corrs {
            if let Some(chans) = selected_chans {
                for &k in chans {
                    if (p_words[k >> 6] & (1u64 << (k & 63))) != 0 {
                        modified.set(base + c * n_chan + k);
                    }
                }
            } else {
                modified.or_range_from(base + c * n_chan, n_chan, p_words);
            }
        }
    }
}

/// Dispatch `mapped` events in parallel to ONLY active groups, sorted by
/// `(group_id, time_slot)` to minimize out-of-order staging inside each block.
pub(super) fn dispatch_active_groups<S: Send>(
    states: &mut [S],
    mapped: &[(usize, ScanEvent)],
    sorted_buf: &mut Vec<(usize, ScanEvent)>,
    ranges_buf: &mut Vec<(usize, std::ops::Range<usize>)>,
    f: impl Fn(&mut S, &[(usize, ScanEvent)]) + Sync,
) {
    if mapped.is_empty() {
        return;
    }
    sorted_buf.clear();
    sorted_buf.extend_from_slice(mapped);
    let cmp = |a: &(usize, ScanEvent), b: &(usize, ScanEvent)| {
        a.1.group_id
            .cmp(&b.1.group_id)
            .then_with(|| a.1.time_slot.cmp(&b.1.time_slot))
    };
    if sorted_buf.len() >= 2_048 {
        sorted_buf.par_sort_unstable_by(cmp);
    } else {
        sorted_buf.sort_unstable_by(cmp);
    }
    ranges_buf.clear();
    let mut start = 0usize;
    while start < sorted_buf.len() {
        let gid = sorted_buf[start].1.group_id;
        let mut end = start + 1;
        while end < sorted_buf.len() && sorted_buf[end].1.group_id == gid {
            end += 1;
        }
        ranges_buf.push((gid, start..end));
        start = end;
    }
    let mut tasks: Vec<(&mut S, &[(usize, ScanEvent)])> = Vec::with_capacity(ranges_buf.len());
    let mut rest = states;
    let mut base_gid = 0usize;
    for &(gid, ref range) in ranges_buf.iter() {
        let (_skip, tail) = rest.split_at_mut(gid - base_gid);
        let (state, after) = tail.split_first_mut().expect("valid group_id");
        rest = after;
        base_gid = gid + 1;
        tasks.push((state, &sorted_buf[range.clone()]));
    }
    tasks
        .into_par_iter()
        .for_each(|(state, slice)| f(state, slice));
}

fn map_unique_rows(chunk: &[ScanEvent]) -> (Vec<usize>, Vec<(usize, ScanEvent)>) {
    let mut unique_rows = Vec::with_capacity(chunk.len());
    let mut mapped = Vec::with_capacity(chunk.len());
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
    (unique_rows, mapped)
}

type PackedSubblock = (Vec<(usize, ScanEvent)>, PackedBlockBuffers);

fn read_packed_chunk(
    table: &Table,
    cols: PackedVisColumns,
    chunk: &[ScanEvent],
    group_ddid: &[i32],
    path: &str,
    flag_session: &mut TileReadSession,
) -> Result<Option<Vec<PackedSubblock>>, FlaggingError> {
    let (unique_rows, mapped) = map_unique_rows(chunk);
    if let Some(buf) = PackedBlockBuffers::read(table, cols, &unique_rows, path, flag_session)? {
        return Ok(Some(vec![(mapped, buf)]));
    }
    // Mixed-shape block (e.g. multiple DDIDs with different channel counts):
    // split by DDID while preserving ascending row order inside each sub-block.
    let mut by_ddid = BTreeMap::<i32, Vec<ScanEvent>>::new();
    for &ev in chunk {
        by_ddid.entry(group_ddid[ev.group_id]).or_default().push(ev);
    }
    if by_ddid.len() <= 1 {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(by_ddid.len());
    for sub_events in by_ddid.into_values() {
        let (sub_rows, sub_mapped) = map_unique_rows(&sub_events);
        let Some(buf) = PackedBlockBuffers::read(table, cols, &sub_rows, path, flag_session)?
        else {
            return Ok(None);
        };
        out.push((sub_mapped, buf));
    }
    Ok(Some(out))
}

/// Read an ascending block of events, splitting by `ddid` only if mixed shapes occur.
/// Double-buffers disk reads against `on_subblock` compute when multiple blocks exist.
pub(super) fn visit_packed_blocks_sized<F>(
    ms: &MeasurementSet,
    cols: PackedVisColumns,
    events: &[ScanEvent],
    group_ddid: &[i32],
    block_rows: usize,
    cancellation: Option<&Cancellation>,
    mut on_subblock: F,
) -> Result<bool, FlaggingError>
where
    F: FnMut(&[(usize, ScanEvent)], PackedBlock<'_>) -> Result<(), FlaggingError>,
{
    let block_rows = block_rows.max(1);
    let path = display_ms_path(ms);
    let table = ms.main_table();
    if events.len() <= block_rows {
        let mut flag_session = TileReadSession::new();
        for chunk in events.chunks(block_rows) {
            check_cancelled(cancellation)?;
            let Some(subblocks) =
                read_packed_chunk(table, cols, chunk, group_ddid, &path, &mut flag_session)?
            else {
                return Ok(false);
            };
            for (mapped, buf) in subblocks {
                on_subblock(&mapped, buf.view())?;
            }
        }
        return Ok(true);
    }
    std::thread::scope(|scope| {
        let (tx, rx) =
            std::sync::mpsc::sync_channel::<Result<Option<Vec<PackedSubblock>>, FlaggingError>>(1);
        let path_ref = &path;
        let reader = scope.spawn(move || {
            let mut flag_session = TileReadSession::new();
            for chunk in events.chunks(block_rows) {
                if let Err(err) = check_cancelled(cancellation) {
                    let _ = tx.send(Err(err));
                    return;
                }
                let item =
                    read_packed_chunk(table, cols, chunk, group_ddid, path_ref, &mut flag_session);
                let stop = !matches!(&item, Ok(Some(_)));
                if tx.send(item).is_err() || stop {
                    return;
                }
            }
        });
        let mut status = Ok(true);
        for item in rx {
            if let Err(err) = check_cancelled(cancellation) {
                status = Err(err);
                break;
            }
            match item {
                Ok(Some(subblocks)) => {
                    for (mapped, buf) in subblocks {
                        if let Err(err) = on_subblock(&mapped, buf.view()) {
                            status = Err(err);
                            break;
                        }
                    }
                    if status.is_err() {
                        break;
                    }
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
    })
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
        let mut data = vec![false; self.n_corr * self.n_chan];
        self.unpack_fortran_into(&mut data);
        ArrayD::from_shape_vec(IxDyn(&[self.n_corr, self.n_chan]).f(), data)
            .expect("exact CompactFlagUpdate shape")
    }

    pub(super) fn unpack_fortran_into(&self, out: &mut [bool]) {
        let n_corr = self.n_corr;
        let n_chan = self.n_chan;
        if n_corr == 1 || n_chan == 1 {
            let total = n_corr * n_chan;
            for (wi, &w) in self.bits.iter().enumerate() {
                let base = wi * 64;
                let rem = (total - base).min(64);
                for b in 0..rem {
                    out[base + b] = ((w >> b) & 1) != 0;
                }
            }
            return;
        }
        for c in 0..n_corr {
            let c_base = c * n_chan;
            for k in 0..n_chan {
                let bit = c_base + k;
                out[k * n_corr + c] = (self.bits[bit >> 6] & (1u64 << (bit & 63))) != 0;
            }
        }
    }

    fn all_set(&self) -> bool {
        let total = self.n_corr * self.n_chan;
        let n_words = total.div_ceil(64);
        if n_words == 0 {
            return true;
        }
        if self.bits[..n_words - 1].iter().any(|&w| w != !0u64) {
            return false;
        }
        let tail = total & 63;
        let mask = if tail == 0 { !0u64 } else { (1u64 << tail) - 1 };
        (self.bits[n_words - 1] & mask) == mask
    }
}

/// Borrowed view over a flag-only packed block (`[n_corr, n_chan, n_rows]`, Fortran order).
pub(super) struct PackedFlagBlock<'a> {
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    flags: FlagView<'a>,
}

impl<'a> PackedFlagBlock<'a> {
    #[inline]
    pub(super) fn flag(&self, row_slot: usize, corr: usize, chan: usize) -> bool {
        match self.flags {
            FlagView::Bits(bits) => bits.is_flagged(row_slot, corr, chan),
            FlagView::Bool(slice) => slice[(row_slot * self.n_chan + chan) * self.n_corr + corr],
        }
    }

    #[inline]
    pub(super) fn any_flagged_in_row(&self, row_slot: usize) -> bool {
        match self.flags {
            FlagView::Bits(bits) => {
                let row = bits.row(row_slot);
                let (chunks, rem) = row.as_chunks::<8>();
                chunks.iter().any(|c| u64::from_ne_bytes(*c) != 0) || rem.iter().any(|&b| b != 0)
            }
            FlagView::Bool(slice) => {
                let len = self.n_corr * self.n_chan;
                let base = row_slot * len;
                slice[base..base + len].iter().any(|&f| f)
            }
        }
    }
}

pub(super) fn read_packed_flag_bits_block(
    table: &Table,
    rows: &[usize],
    path: &str,
) -> Result<Option<PackedBoolBits2D>, FlaggingError> {
    let mut session = TileReadSession::new();
    read_packed_flag_bits_block_with_session(table, rows, path, &mut session)
}

pub(super) fn read_packed_flag_bits_block_with_session(
    table: &Table,
    rows: &[usize],
    path: &str,
    session: &mut TileReadSession,
) -> Result<Option<PackedBoolBits2D>, FlaggingError> {
    table
        .column_accessor(FLAG_COLUMN)
        .and_then(|acc| acc.read_packed_bool_bits_uncached_with_session(rows, session))
        .map_err(|e| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason: format!("read packed {FLAG_COLUMN} bits: {e}"),
        })
}

pub(super) fn read_packed_flag_block(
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

fn read_flag_storage_with_session(
    table: &Table,
    rows: &[usize],
    path: &str,
    session: &mut TileReadSession,
) -> Result<Option<FlagStorage>, FlaggingError> {
    if let Some(bits) = read_packed_flag_bits_block_with_session(table, rows, path, session)? {
        return Ok(Some(FlagStorage::Bits(bits)));
    }
    Ok(read_packed_flag_block(table, rows, path)?.map(FlagStorage::Bool))
}

type PackedFlagSubblock = (Vec<(usize, ScanEvent)>, FlagStorage);

fn read_packed_flag_chunk(
    table: &Table,
    chunk: &[ScanEvent],
    group_ddid: &[i32],
    path: &str,
    session: &mut TileReadSession,
) -> Result<Option<Vec<PackedFlagSubblock>>, FlaggingError> {
    let (unique_rows, mapped) = map_unique_rows(chunk);
    if let Some(storage) = read_flag_storage_with_session(table, &unique_rows, path, session)? {
        return Ok(Some(vec![(mapped, storage)]));
    }
    let mut by_ddid = BTreeMap::<i32, Vec<ScanEvent>>::new();
    for &ev in chunk {
        by_ddid.entry(group_ddid[ev.group_id]).or_default().push(ev);
    }
    if by_ddid.len() <= 1 {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(by_ddid.len());
    for sub_events in by_ddid.into_values() {
        let (sub_rows, sub_mapped) = map_unique_rows(&sub_events);
        let Some(storage) = read_flag_storage_with_session(table, &sub_rows, path, session)? else {
            return Ok(None);
        };
        out.push((sub_mapped, storage));
    }
    Ok(Some(out))
}

/// Read ascending blocks of `FLAG` only, splitting by `ddid` when mixed shapes occur.
/// Double-buffers disk reads against `on_subblock` compute when multiple blocks exist.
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
    let call_subblocks =
        |subblocks: Vec<PackedFlagSubblock>, on_subblock: &mut F| -> Result<bool, FlaggingError> {
            for (mapped, storage) in subblocks {
                let shape = storage.shape();
                let view = PackedFlagBlock {
                    n_corr: shape[0],
                    n_chan: shape[1],
                    flags: storage.view(),
                };
                if !on_subblock(&mapped, view)? {
                    return Ok(false);
                }
            }
            Ok(true)
        };
    if events.len() <= TILE_SCAN_BLOCK_ROWS {
        let mut session = TileReadSession::new();
        for chunk in events.chunks(TILE_SCAN_BLOCK_ROWS) {
            check_cancelled(cancellation)?;
            let Some(subblocks) =
                read_packed_flag_chunk(table, chunk, group_ddid, &path, &mut session)?
            else {
                return Ok(false);
            };
            if !call_subblocks(subblocks, &mut on_subblock)? {
                return Ok(false);
            }
        }
        return Ok(true);
    }
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel::<
            Result<Option<Vec<PackedFlagSubblock>>, FlaggingError>,
        >(1);
        let path_ref = &path;
        let reader = scope.spawn(move || {
            let mut session = TileReadSession::new();
            for chunk in events.chunks(TILE_SCAN_BLOCK_ROWS) {
                if let Err(err) = check_cancelled(cancellation) {
                    let _ = tx.send(Err(err));
                    return;
                }
                let item = read_packed_flag_chunk(table, chunk, group_ddid, path_ref, &mut session);
                let stop = !matches!(&item, Ok(Some(_)));
                if tx.send(item).is_err() || stop {
                    return;
                }
            }
        });
        let mut status = Ok(true);
        for item in rx {
            if let Err(err) = check_cancelled(cancellation) {
                status = Err(err);
                break;
            }
            match item {
                Ok(Some(subblocks)) => match call_subblocks(subblocks, &mut on_subblock) {
                    Ok(true) => {}
                    Ok(false) => {
                        status = Ok(false);
                        break;
                    }
                    Err(err) => {
                        status = Err(err);
                        break;
                    }
                },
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

/// Persist compact bitpacked flag updates directly as `BoolGrid` batches via
/// `MeasurementSetWriteSession`, bypassing `Table` pending cells and per-row
/// `table_flag_len` / `clone_flag_matrix`. Falls back to staged writes when
/// `direct_persist` is false or the MS is memory-backed.
pub(super) fn write_compact_updates(
    ms: &mut MeasurementSet,
    updates: Vec<CompactFlagUpdate>,
    changed_samples: usize,
    update_flag_row: bool,
    direct_persist: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    if direct_persist && ms.path().is_some() {
        return write_compact_updates_direct(
            ms,
            updates,
            changed_samples,
            update_flag_row,
            cancellation,
        );
    }
    write_compact_updates_batched(ms, updates, changed_samples, update_flag_row, cancellation)
}

fn write_compact_updates_direct(
    ms: &mut MeasurementSet,
    mut updates: Vec<CompactFlagUpdate>,
    changed_samples: usize,
    update_flag_row: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let mut total = ChangeSet {
        changed_samples,
        already_persisted: true,
        ..ChangeSet::default()
    };
    if updates.is_empty() {
        return Ok(total);
    }
    let ms_path = display_ms_path(ms);
    if updates.len() >= 16_384 {
        updates.par_sort_unstable_by_key(|u| u.ms_row);
    } else {
        updates.sort_unstable_by_key(|u| u.ms_row);
    }
    let plan_rows: Vec<usize> = updates.iter().map(|u| u.ms_row).collect();
    let max_flag_bytes = updates
        .iter()
        .map(|u| u.n_corr * u.n_chan)
        .max()
        .unwrap_or(0);
    let new_flag_rows = if update_flag_row {
        let current = load_bool_cells(ms.main_table(), &plan_rows, FLAG_ROW_COLUMN, &ms_path)?;
        let next: Vec<bool> = if updates.len() >= 4_096 {
            updates.par_iter().map(CompactFlagUpdate::all_set).collect()
        } else {
            updates.iter().map(CompactFlagUpdate::all_set).collect()
        };
        let changed = current.iter().zip(&next).filter(|(c, n)| c != n).count();
        (changed > 0).then_some((next, changed))
    } else {
        None
    };
    let mut columns = vec![MeasurementSetWriteColumnPlan {
        name: FLAG_COLUMN.to_string(),
        bytes_per_row: max_flag_bytes,
        mode: MeasurementSetColumnWriteMode::Replace,
        storage_manager: MeasurementSetColumnStorage::Persisted,
        tile_shape: None,
        create_source_column: None,
    }];
    if new_flag_rows.is_some() {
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
            path: ms_path.clone(),
            reason: format!("plan direct FLAG mutation: {error}"),
        }
    })?;
    let write_plan =
        MeasurementSetWritePlan::selected_row_mutation(plan_rows.clone(), columns, resources)
            .map_err(|error| FlaggingError::MutateFlags {
                path: ms_path.clone(),
                reason: format!("plan direct FLAG mutation: {error}"),
            })?;
    let batch_rows = write_plan.batch_rows();
    #[cfg(feature = "flagdata-test-hooks")]
    super::test_hooks::observe(super::test_hooks::Checkpoint::BeforeCommit);
    check_cancelled(cancellation)?;
    let mut write_session = start_flag_mutation(ms, write_plan, &ms_path, cancellation)?;
    let mut offset = 0usize;
    let flag_row_vals = new_flag_rows.as_ref().map(|(vals, _)| vals.as_slice());
    while offset < updates.len() {
        check_cancelled(cancellation)?;
        let chunk_end = (offset + batch_rows).min(updates.len());
        let chunk = &updates[offset..chunk_end];
        let shape = (chunk[0].n_corr, chunk[0].n_chan);
        let run_end = offset
            + chunk
                .iter()
                .position(|u| (u.n_corr, u.n_chan) != shape)
                .unwrap_or(chunk.len());
        let (batch_slice, batch_range) = if run_end - offset >= 64 || run_end == chunk_end {
            (&updates[offset..run_end], offset..run_end)
        } else {
            (chunk, offset..chunk_end)
        };
        let uniform =
            batch_slice.iter().all(|u| (u.n_corr, u.n_chan) == shape) && shape.0 > 0 && shape.1 > 0;
        let flag_values = if uniform {
            let cell_len = shape.0 * shape.1;
            let mut packed = vec![false; batch_slice.len() * cell_len];
            if batch_slice.len() >= 1_024 {
                packed
                    .par_chunks_mut(cell_len)
                    .zip(batch_slice.par_iter())
                    .for_each(|(dst, u)| u.unpack_fortran_into(dst));
            } else {
                for (i, u) in batch_slice.iter().enumerate() {
                    u.unpack_fortran_into(&mut packed[i * cell_len..(i + 1) * cell_len]);
                }
            }
            MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape: [shape.0, shape.1],
                values: Arc::new(packed),
            }
        } else {
            let arrays = batch_slice
                .iter()
                .map(|u| {
                    let mut buf = vec![false; u.n_corr * u.n_chan];
                    u.unpack_fortran_into(&mut buf);
                    ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[u.n_corr, u.n_chan]).f(), buf)
                            .expect("exact CompactFlagUpdate shape"),
                    )
                })
                .collect();
            MeasurementSetMutationColumnValues::Arrays(arrays)
        };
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
        offset = if run_end - offset >= 64 || run_end == chunk_end {
            run_end
        } else {
            chunk_end
        };
    }
    write_session
        .finish_mutation()
        .map_err(|error| FlaggingError::MutateFlags {
            path: ms_path.clone(),
            reason: format!("save direct FLAG rows: {error}"),
        })?;
    #[cfg(feature = "flagdata-test-hooks")]
    super::test_hooks::observe(super::test_hooks::Checkpoint::MainCommitted);
    total.changed_rows = plan_rows.len();
    total.changed_row_indices = plan_rows;
    total.changed_flag_row_rows = new_flag_rows.map_or(0, |(_, count)| count);
    Ok(total)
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
    let n_words = total.div_ceil(64);
    let mut changed = 0usize;
    let mut bits = vec![0u64; n_words];
    let mut rem = total;
    for (wi, slot) in bits.iter_mut().enumerate() {
        let take = rem.min(64);
        let off = base_bit + wi * 64;
        let orig_w = orig.word_at(off, take);
        let mod_w = modified.word_at(off, take);
        changed += (mod_w & !orig_w).count_ones() as usize;
        *slot = orig_w | mod_w;
        rem -= take;
    }
    if changed == 0 {
        return None;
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

#[cfg(test)]
mod flag_storage_tests {
    use super::*;

    #[test]
    fn flag_storage_bits_and_bool_views_are_identical() {
        let (n_corr, n_chan, n_rows) = (4usize, 10usize, 5usize);
        let row_elems = n_corr * n_chan;
        let row_bytes = row_elems / 8;
        let mut data = Vec::with_capacity(n_rows * row_elems);
        let mut bools = Vec::with_capacity(n_rows * row_elems);
        let mut packed_bytes = vec![0u8; n_rows * row_bytes];
        for r in 0..n_rows {
            for idx in 0..row_elems {
                data.push(Complex32::new((r * 100 + idx) as f32, -(idx as f32)));
                let flagged = match r {
                    0 => false,
                    1 => true,
                    _ => (r * 17 + idx * 5) % 4 == 0,
                };
                bools.push(flagged);
                if flagged {
                    packed_bytes[r * row_bytes + (idx >> 3)] |= 1u8 << (idx & 7);
                }
            }
        }
        let bits = PackedBoolBits2D::new([n_corr, n_chan, n_rows], row_bytes, packed_bytes);
        let arr = ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan, n_rows]).f(), bools).unwrap();
        let s_bits = FlagStorage::Bits(bits);
        let s_bool = FlagStorage::Bool(arr);
        assert_eq!(s_bits.shape(), s_bool.shape());

        let blk_bits = PackedBlock {
            n_corr,
            n_chan,
            data: &data,
            flags: s_bits.view(),
        };
        let blk_bool = PackedBlock {
            n_corr,
            n_chan,
            data: &data,
            flags: s_bool.view(),
        };
        let fb_bits = PackedFlagBlock {
            n_corr,
            n_chan,
            flags: s_bits.view(),
        };
        let fb_bool = PackedFlagBlock {
            n_corr,
            n_chan,
            flags: s_bool.view(),
        };
        let mut scratch_bits = Vec::new();
        let mut scratch_bool = Vec::new();
        for r in 0..n_rows {
            assert_eq!(blk_bits.count_row_flags(r), blk_bool.count_row_flags(r));
            assert_eq!(fb_bits.any_flagged_in_row(r), fb_bool.any_flagged_in_row(r));
            assert_eq!(fb_bits.any_flagged_in_row(r), r != 0);
            let (d1, f1) = blk_bits.row_data_and_flags_into(r, &mut scratch_bits);
            let (d2, f2) = blk_bool.row_data_and_flags_into(r, &mut scratch_bool);
            assert_eq!(d1, d2);
            assert_eq!(f1, f2);
            for k in 0..n_chan {
                for c in 0..n_corr {
                    assert_eq!(blk_bits.flag(r, c, k), blk_bool.flag(r, c, k));
                    assert_eq!(fb_bits.flag(r, c, k), fb_bool.flag(r, c, k));
                    assert_eq!(blk_bits.flag(r, c, k), f1[k * n_corr + c]);
                }
            }
        }
    }
}
