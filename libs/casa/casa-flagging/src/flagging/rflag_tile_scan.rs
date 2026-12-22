// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ascending-row packed tile-scan execution for `flagdata(mode='rflag')`.
//!
//! Scans MS rows once per pass in strictly ascending disk order using
//! `packed_2d_cells_uncached`, avoiding `O(N_baselines)` tile re-reads while
//! matching `rflag_stream` / `rflag_fast` arithmetic bit-for-bit.

use std::collections::{BTreeMap, HashMap};

use casa_core::Complex32;
use casa_ms::MeasurementSet;
use rayon::prelude::*;

use super::clip_columns::PackedVisColumns;
use super::clip_time::ClipTimedRow;
use super::correlation::{ClipProjection, RflagCorrelations};
use super::rflag::{
    ChannelHistogram, RFlagHistograms, RFlagThresholds, rflag_clamped_deviation,
    rflag_time_window_at,
};
use super::rflag_fast::merge_rflag_histograms;
use super::tfcrop::median_in_place;
use super::tile_scan::{
    BitGrid, CompactFlagUpdate, PackedBlock, ScanEvent, adaptive_tile_scan_block_rows,
    build_compact_flag_update, count_true_bools, dispatch_active_groups, extend_bitpacked_baseline,
    probe_packed_complex32, resolve_spw_channels, visit_packed_blocks_sized, write_compact_updates,
};
use super::{
    ChangeSet, ChannelSelection, FieldSpwKey, FlagDataRequest, FlagSummary, FlaggingError,
    data_description_spw_map, display_ms_path,
};

/// Cap on cached Pass-1 `(avg_r, avg_i, std_r, std_i)` stats across all groups (512 MiB).
const MAX_CACHED_SPECTRAL_STATS_BYTES: usize = 512 * 1024 * 1024;

#[derive(Default)]
struct TimeStdScratch {
    count: Vec<usize>,
    sum_real: Vec<f64>,
    sum_imag: Vec<f64>,
    sumsq_real: Vec<f64>,
    sumsq_imag: Vec<f64>,
}

impl TimeStdScratch {
    fn reset(&mut self, len: usize) {
        self.count.clear();
        self.count.resize(len, 0);
        self.sum_real.clear();
        self.sum_real.resize(len, 0.0);
        self.sum_imag.clear();
        self.sum_imag.resize(len, 0.0);
        self.sumsq_real.clear();
        self.sumsq_real.resize(len, 0.0);
        self.sumsq_imag.clear();
        self.sumsq_imag.resize(len, 0.0);
    }

    /// Accumulate `[start..=stop]` with `t` outer / `k` inner, preserving exact
    /// ascending-`t` `f64` sum order per channel.
    #[allow(clippy::too_many_arguments)]
    fn accumulate_ring(
        &mut self,
        data: &[Complex32],
        flags: &[bool],
        ring_cap: usize,
        n_corr: usize,
        n_chan: usize,
        corr: usize,
        start: usize,
        stop: usize,
    ) {
        self.reset(n_chan);
        let row_stride = n_corr * n_chan;
        let corr_off = corr * n_chan;
        for t in start..=stop {
            let base = (t % ring_cap) * row_stride + corr_off;
            let d_slice = &data[base..base + n_chan];
            let f_slice = &flags[base..base + n_chan];
            for k in 0..n_chan {
                if !f_slice[k] {
                    let v = d_slice[k];
                    self.count[k] += 1;
                    self.sum_real[k] += f64::from(v.re);
                    self.sum_imag[k] += f64::from(v.im);
                    self.sumsq_real[k] += f64::from(v.re * v.re);
                    self.sumsq_imag[k] += f64::from(v.im * v.im);
                }
            }
        }
    }

    #[inline]
    fn dev_at(&self, k: usize) -> Option<f64> {
        let count = self.count[k];
        if count == 0 {
            return None;
        }
        let w = count as f64;
        let ar = self.sum_real[k] / w;
        let ai = self.sum_imag[k] / w;
        let vr = self.sumsq_real[k] / w - ar * ar;
        let vi = self.sumsq_imag[k] / w - ai * ai;
        Some((vr.max(0.0) + vi.max(0.0)).sqrt())
    }
}

struct RflagGroupMeta {
    chunk_id: usize,
    ddid: i32,
    field: i32,
    spw: i32,
    n_times: usize,
    corrs: Vec<usize>,
    /// `None` means all channels `0..n_chan`.
    selected_chans: Option<Vec<usize>>,
}

struct Pass1GroupState {
    meta: RflagGroupMeta,
    n_corr: usize,
    n_chan: usize,
    window_size: usize,
    ring_cap: usize,
    next_time: usize,
    next_center: usize,
    ring_data: Vec<Complex32>,
    ring_flags: Vec<bool>,
    pending: BTreeMap<usize, (Vec<Complex32>, Vec<bool>)>,
    free_bufs: Vec<(Vec<Complex32>, Vec<bool>)>,
    cache_stats: bool,
    spectral_stats: Vec<[f64; 4]>,
    hist: RFlagHistograms,
    real_buf: Vec<f64>,
    imag_buf: Vec<f64>,
    time_scratch: TimeStdScratch,
}

impl Pass1GroupState {
    fn new(meta: RflagGroupMeta, window_size: usize, cache_stats: bool) -> Self {
        let effective = meta.n_times.min(window_size);
        let delta = effective.saturating_sub(1) / 2;
        let ring_cap = (2 * delta + 1).max(1);
        let mut next_center = 0usize;
        while next_center < meta.n_times
            && rflag_time_window_at(meta.n_times, window_size, next_center).is_none()
        {
            next_center += 1;
        }
        Self {
            meta,
            n_corr: 0,
            n_chan: 0,
            window_size,
            ring_cap,
            next_time: 0,
            next_center,
            ring_data: Vec::new(),
            ring_flags: Vec::new(),
            pending: BTreeMap::new(),
            free_bufs: Vec::new(),
            cache_stats,
            spectral_stats: Vec::new(),
            hist: RFlagHistograms::default(),
            real_buf: Vec::new(),
            imag_buf: Vec::new(),
            time_scratch: TimeStdScratch::default(),
        }
    }

    fn ensure_layout(&mut self, n_corr: usize, n_chan: usize) {
        if self.n_chan != 0 {
            return;
        }
        self.n_corr = n_corr;
        self.n_chan = n_chan;
        let n_sel_corr = self.meta.corrs.len();
        let n_sel_chan = self.meta.selected_chans.as_ref().map_or(n_chan, Vec::len);
        let slots = self.ring_cap * n_sel_corr * n_sel_chan;
        self.ring_data.resize(slots, Complex32::new(0.0, 0.0));
        self.ring_flags.resize(slots, true);
        if self.cache_stats && n_sel_corr > 0 && n_sel_chan > 0 {
            self.spectral_stats
                .resize(self.meta.n_times * n_sel_corr, [0.0; 4]);
        }
        self.real_buf.reserve(n_sel_chan);
        self.imag_buf.reserve(n_sel_chan);
    }

    fn push_block_row(
        &mut self,
        time_slot: usize,
        row_slot: usize,
        block: &PackedBlock<'_>,
        row_flag_buf: &mut Vec<bool>,
    ) {
        self.ensure_layout(block.n_corr, block.n_chan);
        let n_sel_corr = self.meta.corrs.len();
        let n_sel_chan = self
            .meta
            .selected_chans
            .as_ref()
            .map_or(self.n_chan, Vec::len);
        if n_sel_corr == 0 || n_sel_chan == 0 {
            return;
        }
        if time_slot == self.next_time {
            self.ingest_direct(time_slot, row_slot, block, row_flag_buf);
            self.next_time += 1;
            while let Some((data, flags)) = self.pending.remove(&self.next_time) {
                self.ingest_owned(self.next_time, &data, &flags);
                self.free_bufs.push((data, flags));
                self.next_time += 1;
            }
        } else {
            let need = n_sel_corr * n_sel_chan;
            let (mut data, mut flags) = self
                .free_bufs
                .pop()
                .unwrap_or_else(|| (Vec::with_capacity(need), Vec::with_capacity(need)));
            data.clear();
            flags.clear();
            for &c in &self.meta.corrs {
                if let Some(chans) = &self.meta.selected_chans {
                    for &k in chans {
                        data.push(block.vis(row_slot, c, k));
                        flags.push(block.flag(row_slot, c, k));
                    }
                } else {
                    for k in 0..self.n_chan {
                        data.push(block.vis(row_slot, c, k));
                        flags.push(block.flag(row_slot, c, k));
                    }
                }
            }
            self.pending.insert(time_slot, (data, flags));
        }
    }

    fn ingest_direct(
        &mut self,
        t: usize,
        row_slot: usize,
        block: &PackedBlock<'_>,
        row_flag_buf: &mut Vec<bool>,
    ) {
        let n_sel_corr = self.meta.corrs.len();
        let n_sel_chan = self
            .meta
            .selected_chans
            .as_ref()
            .map_or(self.n_chan, Vec::len);
        let ring_idx = (t % self.ring_cap) * n_sel_corr * n_sel_chan;
        if let Some(chans) = &self.meta.selected_chans {
            for (ki, &k) in chans.iter().enumerate() {
                for (ci, &c) in self.meta.corrs.iter().enumerate() {
                    let dst = ring_idx + ci * n_sel_chan + ki;
                    self.ring_data[dst] = block.vis(row_slot, c, k);
                    self.ring_flags[dst] = block.flag(row_slot, c, k);
                }
            }
        } else {
            let (d_row, f_row) = block.row_data_and_flags_into(row_slot, row_flag_buf);
            let n_corr = block.n_corr;
            for k in 0..self.n_chan {
                let row_off = k * n_corr;
                for (ci, &c) in self.meta.corrs.iter().enumerate() {
                    let dst = ring_idx + ci * n_sel_chan + k;
                    self.ring_data[dst] = d_row[row_off + c];
                    self.ring_flags[dst] = f_row[row_off + c];
                }
            }
        }
        self.process_ready_row(t, n_sel_corr, n_sel_chan);
    }

    fn ingest_owned(&mut self, t: usize, data: &[Complex32], flags: &[bool]) {
        let n_sel_corr = self.meta.corrs.len();
        let n_sel_chan = self
            .meta
            .selected_chans
            .as_ref()
            .map_or(self.n_chan, Vec::len);
        let row_len = n_sel_corr * n_sel_chan;
        let ring_idx = (t % self.ring_cap) * row_len;
        self.ring_data[ring_idx..ring_idx + row_len].copy_from_slice(data);
        self.ring_flags[ring_idx..ring_idx + row_len].copy_from_slice(flags);
        self.process_ready_row(t, n_sel_corr, n_sel_chan);
    }

    fn process_ready_row(&mut self, t: usize, n_sel_corr: usize, n_sel_chan: usize) {
        let key: FieldSpwKey = (self.meta.field, self.meta.spw);
        let row_base = (t % self.ring_cap) * n_sel_corr * n_sel_chan;
        let freq_hist = self
            .hist
            .freq
            .entry(key)
            .or_insert_with(|| ChannelHistogram::new(n_sel_chan));
        for ci in 0..n_sel_corr {
            let start = row_base + ci * n_sel_chan;
            let data = &self.ring_data[start..start + n_sel_chan];
            let flags = &self.ring_flags[start..start + n_sel_chan];
            let (avg_r, avg_i, std_r, std_i, has_data) = spectral_stats_slice(
                data,
                flags,
                &mut self.real_buf,
                &mut self.imag_buf,
                self.cache_stats,
            );
            if self.cache_stats {
                self.spectral_stats[t * n_sel_corr + ci] = [avg_r, avg_i, std_r, std_i];
            }
            if has_data {
                for k in 0..n_sel_chan {
                    if !flags[k] {
                        freq_hist.add(k, (f64::from(data[k].re) - avg_r).abs());
                        freq_hist.add(k, (f64::from(data[k].im) - avg_i).abs());
                    }
                }
            }
        }
        while let Some((start, stop)) =
            rflag_time_window_at(self.meta.n_times, self.window_size, self.next_center)
        {
            if stop != t {
                break;
            }
            let time_hist = self
                .hist
                .time
                .entry(key)
                .or_insert_with(|| ChannelHistogram::new(n_sel_chan));
            for ci in 0..n_sel_corr {
                self.time_scratch.accumulate_ring(
                    &self.ring_data,
                    &self.ring_flags,
                    self.ring_cap,
                    n_sel_corr,
                    n_sel_chan,
                    ci,
                    start,
                    stop,
                );
                for k in 0..n_sel_chan {
                    if let Some(dev) = self.time_scratch.dev_at(k) {
                        time_hist.add(k, dev);
                    }
                }
            }
            self.next_center += 1;
        }
    }
}

struct Pass2GroupState {
    meta: RflagGroupMeta,
    n_corr: usize,
    n_chan: usize,
    window_size: usize,
    ring_cap: usize,
    timedev: f64,
    freqdev: f64,
    spectral_min: f64,
    spectral_max: f64,
    extendflags: bool,
    next_time: usize,
    next_center: usize,
    next_emit: usize,
    ring_ms_row: Vec<usize>,
    ring_data: Vec<Complex32>,
    ring_orig: Vec<bool>,
    ring_mod: Vec<bool>,
    pending: BTreeMap<usize, (usize, Vec<Complex32>, Vec<bool>)>,
    free_bufs: Vec<(Vec<Complex32>, Vec<bool>)>,
    cached_stats: Vec<[f64; 4]>,
    /// Used only when `extendflags` is true.
    orig_grid: BitGrid,
    mod_grid: BitGrid,
    ms_rows: Vec<usize>,
    /// Finalized row updates emitted when `!extendflags`.
    updates: Vec<CompactFlagUpdate>,
    changed_samples: usize,
    total_samples: usize,
    orig_flagged_samples: usize,
    real_buf: Vec<f64>,
    imag_buf: Vec<f64>,
    time_scratch: TimeStdScratch,
}

impl Pass2GroupState {
    fn new(
        meta: RflagGroupMeta,
        thresholds: &RFlagThresholds,
        request: &FlagDataRequest,
        window_size: usize,
        cached_stats: Vec<[f64; 4]>,
    ) -> Self {
        let key = (meta.field, meta.spw);
        let timedev = thresholds
            .timedev
            .get(&key)
            .copied()
            .unwrap_or(f64::INFINITY);
        let freqdev = thresholds
            .freqdev
            .get(&key)
            .copied()
            .unwrap_or(f64::INFINITY);
        let effective = meta.n_times.min(window_size);
        let delta = effective.saturating_sub(1) / 2;
        let ring_cap = (2 * delta + 1).max(1);
        let mut next_center = 0usize;
        while next_center < meta.n_times
            && rflag_time_window_at(meta.n_times, window_size, next_center).is_none()
        {
            next_center += 1;
        }
        Self {
            meta,
            n_corr: 0,
            n_chan: 0,
            window_size,
            ring_cap,
            timedev,
            freqdev,
            spectral_min: request.spectralmin,
            spectral_max: request.spectralmax,
            extendflags: request.extendflags,
            next_time: 0,
            next_center,
            next_emit: 0,
            ring_ms_row: vec![0; ring_cap],
            ring_data: Vec::new(),
            ring_orig: Vec::new(),
            ring_mod: Vec::new(),
            pending: BTreeMap::new(),
            free_bufs: Vec::new(),
            cached_stats,
            orig_grid: BitGrid::new(0),
            mod_grid: BitGrid::new(0),
            ms_rows: Vec::new(),
            updates: Vec::new(),
            changed_samples: 0,
            total_samples: 0,
            orig_flagged_samples: 0,
            real_buf: Vec::new(),
            imag_buf: Vec::new(),
            time_scratch: TimeStdScratch::default(),
        }
    }

    fn ensure_layout(&mut self, n_corr: usize, n_chan: usize) {
        if self.n_chan != 0 {
            return;
        }
        self.n_corr = n_corr;
        self.n_chan = n_chan;
        let n_sel_chan = self.meta.selected_chans.as_ref().map_or(n_chan, Vec::len);
        let slots = self.ring_cap * n_corr * n_sel_chan;
        self.ring_data.resize(slots, Complex32::new(0.0, 0.0));
        self.ring_orig.resize(slots, true);
        self.ring_mod.resize(slots, false);
        if self.extendflags {
            let total_bits = self.meta.n_times * n_corr * n_chan;
            self.orig_grid = BitGrid::new(total_bits);
            self.mod_grid = BitGrid::new(total_bits);
            self.ms_rows.resize(self.meta.n_times, 0);
        }
        if self.cached_stats.is_empty() {
            self.real_buf.reserve(n_sel_chan);
            self.imag_buf.reserve(n_sel_chan);
        }
    }

    fn push_block_row(
        &mut self,
        time_slot: usize,
        ms_row: usize,
        row_slot: usize,
        block: &PackedBlock<'_>,
        row_flag_buf: &mut Vec<bool>,
    ) {
        self.ensure_layout(block.n_corr, block.n_chan);
        let n_corr = self.n_corr;
        let n_chan = self.n_chan;
        let n_sel_chan = self.meta.selected_chans.as_ref().map_or(n_chan, Vec::len);
        if self.extendflags {
            self.ms_rows[time_slot] = ms_row;
            let base = time_slot * n_corr * n_chan;
            for k in 0..n_chan {
                for c in 0..n_corr {
                    if block.flag(row_slot, c, k) {
                        self.orig_grid.set(base + c * n_chan + k);
                    }
                }
            }
        }
        let n_sel_corr = self.meta.corrs.len();
        if time_slot == self.next_time {
            self.ingest_direct(
                time_slot,
                ms_row,
                row_slot,
                block,
                n_sel_corr,
                n_sel_chan,
                row_flag_buf,
            );
            self.next_time += 1;
            while let Some((p_row, data, flags)) = self.pending.remove(&self.next_time) {
                self.ingest_owned(self.next_time, p_row, &data, &flags, n_sel_corr, n_sel_chan);
                self.free_bufs.push((data, flags));
                self.next_time += 1;
            }
        } else {
            let need = n_corr * n_sel_chan;
            let (mut data, mut flags) = self
                .free_bufs
                .pop()
                .unwrap_or_else(|| (Vec::with_capacity(need), Vec::with_capacity(need)));
            data.clear();
            flags.clear();
            for c in 0..n_corr {
                if let Some(chans) = &self.meta.selected_chans {
                    for &k in chans {
                        data.push(block.vis(row_slot, c, k));
                        flags.push(block.flag(row_slot, c, k));
                    }
                } else {
                    for k in 0..n_chan {
                        data.push(block.vis(row_slot, c, k));
                        flags.push(block.flag(row_slot, c, k));
                    }
                }
            }
            self.pending.insert(time_slot, (ms_row, data, flags));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_direct(
        &mut self,
        t: usize,
        ms_row: usize,
        row_slot: usize,
        block: &PackedBlock<'_>,
        n_sel_corr: usize,
        n_sel_chan: usize,
        row_flag_buf: &mut Vec<bool>,
    ) {
        self.emit_before_overwrite(t);
        let slot = t % self.ring_cap;
        self.ring_ms_row[slot] = ms_row;
        let row_stride = self.n_corr * n_sel_chan;
        let base = slot * row_stride;
        if let Some(chans) = &self.meta.selected_chans {
            for (ki, &k) in chans.iter().enumerate() {
                for c in 0..self.n_corr {
                    let dst = base + c * n_sel_chan + ki;
                    self.ring_data[dst] = block.vis(row_slot, c, k);
                    self.ring_orig[dst] = block.flag(row_slot, c, k);
                    self.ring_mod[dst] = false;
                }
            }
        } else {
            let (d_row, f_row) = block.row_data_and_flags_into(row_slot, row_flag_buf);
            let n_corr = self.n_corr;
            for k in 0..self.n_chan {
                let row_off = k * n_corr;
                for c in 0..n_corr {
                    let dst = base + c * n_sel_chan + k;
                    self.ring_data[dst] = d_row[row_off + c];
                    self.ring_orig[dst] = f_row[row_off + c];
                    self.ring_mod[dst] = false;
                }
            }
        }
        self.evaluate_row(t, n_sel_corr, n_sel_chan);
    }

    fn ingest_owned(
        &mut self,
        t: usize,
        ms_row: usize,
        data: &[Complex32],
        flags: &[bool],
        n_sel_corr: usize,
        n_sel_chan: usize,
    ) {
        self.emit_before_overwrite(t);
        let slot = t % self.ring_cap;
        self.ring_ms_row[slot] = ms_row;
        let row_stride = self.n_corr * n_sel_chan;
        let base = slot * row_stride;
        self.ring_data[base..base + row_stride].copy_from_slice(data);
        self.ring_orig[base..base + row_stride].copy_from_slice(flags);
        self.ring_mod[base..base + row_stride].fill(false);
        self.evaluate_row(t, n_sel_corr, n_sel_chan);
    }

    fn evaluate_row(&mut self, t: usize, _n_sel_corr: usize, n_sel_chan: usize) {
        let slot = t % self.ring_cap;
        let row_stride = self.n_corr * n_sel_chan;
        let base = slot * row_stride;
        self.total_samples += row_stride;
        self.orig_flagged_samples += count_true_bools(&self.ring_orig[base..base + row_stride]);
        if self.freqdev >= 0.0 && n_sel_chan > 0 {
            let n_sel_corr = self.meta.corrs.len();
            for (ci, &c) in self.meta.corrs.iter().enumerate() {
                let start = base + c * n_sel_chan;
                let data = &self.ring_data[start..start + n_sel_chan];
                let flags = &self.ring_orig[start..start + n_sel_chan];
                let [avg_r, avg_i, std_r, std_i] = if !self.cached_stats.is_empty() {
                    self.cached_stats[t * n_sel_corr + ci]
                } else {
                    let (ar, ai, sr, si, _) = spectral_stats_slice(
                        data,
                        flags,
                        &mut self.real_buf,
                        &mut self.imag_buf,
                        true,
                    );
                    [ar, ai, sr, si]
                };
                let flag_all = std_r > self.spectral_max
                    || std_i > self.spectral_max
                    || std_r < self.spectral_min
                    || std_i < self.spectral_min;
                for ki in 0..n_sel_chan {
                    if flags[ki] {
                        continue;
                    }
                    let dr = rflag_clamped_deviation((f64::from(data[ki].re) - avg_r).abs(), 0.0);
                    let di = rflag_clamped_deviation((f64::from(data[ki].im) - avg_i).abs(), 0.0);
                    if flag_all || dr > self.freqdev || di > self.freqdev {
                        self.ring_mod[start + ki] = true;
                        if self.extendflags {
                            let k = self.meta.selected_chans.as_ref().map_or(ki, |ch| ch[ki]);
                            self.mod_grid.set((t * self.n_corr + c) * self.n_chan + k);
                        }
                    }
                }
            }
        }
        if self.timedev >= 0.0 && n_sel_chan > 0 {
            while let Some((start, stop)) =
                rflag_time_window_at(self.meta.n_times, self.window_size, self.next_center)
            {
                if stop != t {
                    break;
                }
                for &c in &self.meta.corrs {
                    self.time_scratch.accumulate_ring(
                        &self.ring_data,
                        &self.ring_orig,
                        self.ring_cap,
                        self.n_corr,
                        n_sel_chan,
                        c,
                        start,
                        stop,
                    );
                    for ki in 0..n_sel_chan {
                        if self
                            .time_scratch
                            .dev_at(ki)
                            .is_some_and(|dev| dev > self.timedev)
                        {
                            for s in start..=stop {
                                let idx = (s % self.ring_cap) * row_stride + c * n_sel_chan + ki;
                                if !self.ring_orig[idx] {
                                    self.ring_mod[idx] = true;
                                    if self.extendflags {
                                        let k = self
                                            .meta
                                            .selected_chans
                                            .as_ref()
                                            .map_or(ki, |ch| ch[ki]);
                                        self.mod_grid.set((s * self.n_corr + c) * self.n_chan + k);
                                    }
                                }
                            }
                        }
                    }
                }
                self.next_center += 1;
            }
        }
    }

    fn emit_before_overwrite(&mut self, incoming_t: usize) {
        if self.extendflags || incoming_t < self.ring_cap {
            return;
        }
        let finalize_t = incoming_t - self.ring_cap;
        while self.next_emit <= finalize_t {
            self.emit_row(self.next_emit);
            self.next_emit += 1;
        }
    }

    fn finalize_and_extend(&mut self) {
        debug_assert!(
            self.pending.is_empty(),
            "out-of-order rflag pass2 staging not drained"
        );
        if !self.extendflags {
            while self.next_emit < self.next_time {
                self.emit_row(self.next_emit);
                self.next_emit += 1;
            }
            return;
        }
        if self.n_chan == 0 {
            return;
        }
        let active_corrs: Vec<usize> = (0..self.n_corr).collect();
        extend_bitpacked_baseline(
            self.meta.n_times,
            self.n_corr,
            self.n_chan,
            &active_corrs,
            self.meta.selected_chans.as_deref(),
            None,
            &self.orig_grid,
            &mut self.mod_grid,
        );
        let row_stride = self.n_corr * self.n_chan;
        for t in 0..self.meta.n_times {
            let base = t * row_stride;
            if let Some((update, changed)) = build_compact_flag_update(
                self.ms_rows[t],
                self.n_corr,
                self.n_chan,
                &self.orig_grid,
                &self.mod_grid,
                base,
            ) {
                self.changed_samples += changed;
                self.updates.push(update);
            }
        }
    }

    fn emit_row(&mut self, t: usize) {
        if self.n_chan == 0 {
            return;
        }
        let n_sel_chan = self
            .meta
            .selected_chans
            .as_ref()
            .map_or(self.n_chan, Vec::len);
        let row_stride = self.n_corr * n_sel_chan;
        let base = (t % self.ring_cap) * row_stride;
        let mut changed = 0usize;
        for i in 0..row_stride {
            if self.ring_mod[base + i] && !self.ring_orig[base + i] {
                changed += 1;
            }
        }
        if changed == 0 {
            return;
        }
        self.changed_samples += changed;
        let total = self.n_corr * self.n_chan;
        let mut bits = vec![0u64; total.div_ceil(64)];
        if let Some(chans) = &self.meta.selected_chans {
            // Unselected channels retain their original flags. We only reach here
            // when `!extendflags` and `selected_chans` is `None` (guarded in caller).
            for c in 0..self.n_corr {
                for (ki, &k) in chans.iter().enumerate() {
                    let idx = base + c * n_sel_chan + ki;
                    if self.ring_orig[idx] || self.ring_mod[idx] {
                        let bit = c * self.n_chan + k;
                        bits[bit >> 6] |= 1u64 << (bit & 63);
                    }
                }
            }
        } else {
            for i in 0..total {
                if self.ring_orig[base + i] || self.ring_mod[base + i] {
                    bits[i >> 6] |= 1u64 << (i & 63);
                }
            }
        }
        self.updates.push(CompactFlagUpdate {
            ms_row: self.ring_ms_row[t % self.ring_cap],
            n_corr: self.n_corr,
            n_chan: self.n_chan,
            bits,
        });
    }
}

fn spectral_stats_slice(
    data: &[Complex32],
    flags: &[bool],
    real_buf: &mut Vec<f64>,
    imag_buf: &mut Vec<f64>,
    compute_std: bool,
) -> (f64, f64, f64, f64, bool) {
    real_buf.clear();
    imag_buf.clear();
    for (&v, &flag) in data.iter().zip(flags) {
        if !flag {
            real_buf.push(f64::from(v.re));
            imag_buf.push(f64::from(v.im));
        }
    }
    if real_buf.is_empty() {
        return (0.0, 0.0, 0.0, 0.0, false);
    }
    let avg_r = median_in_place(real_buf);
    let avg_i = median_in_place(imag_buf);
    if !compute_std {
        return (avg_r, avg_i, 0.0, 0.0, true);
    }
    for v in real_buf.iter_mut() {
        *v -= avg_r;
    }
    for v in imag_buf.iter_mut() {
        *v -= avg_i;
    }
    let std_r = 1.4826 * median_in_place(real_buf);
    let std_i = 1.4826 * median_in_place(imag_buf);
    (avg_r, avg_i, std_r, std_i, true)
}

struct RflagPlan {
    metas: Vec<RflagGroupMeta>,
    events: Vec<ScanEvent>,
    group_ddids: Vec<i32>,
    n_chunks: usize,
}

fn build_plan(
    ms: &MeasurementSet,
    cols: PackedVisColumns,
    timed: &[ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&RflagCorrelations>,
) -> Result<Option<RflagPlan>, FlaggingError> {
    let path = display_ms_path(ms);
    let ddid_to_spw = data_description_spw_map(ms)?;
    let mut spw_nchan_cache = HashMap::<i32, usize>::new();
    let spw_table = ms
        .spectral_window()
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.clone(),
            reason: format!("open SPECTRAL_WINDOW: {source}"),
        })?;
    let mut metas = Vec::new();
    let mut events = Vec::with_capacity(timed.len());
    let mut group_ddids = Vec::new();
    let mut chunk_ids = HashMap::<([i32; 5], usize), usize>::new();
    let mut ddid_corrs = HashMap::<i32, Option<Vec<usize>>>::new();
    let mut flag_session = casa_tables::TileReadSession::new();

    for baseline in timed.chunk_by(|l, r| l.baseline_key() == r.baseline_key()) {
        let first = &baseline[0];
        let ddid = first.description();
        let spw = ddid_to_spw
            .get(&ddid)
            .copied()
            .ok_or_else(|| FlaggingError::MutateFlags {
                path: path.clone(),
                reason: format!("DATA_DESC_ID {ddid} has no SPW mapping"),
            })?;
        let n_chan = match spw_nchan_cache.get(&spw) {
            Some(&n) => n,
            None => {
                let n = spw_table.num_chan(spw as usize).map_err(|source| {
                    FlaggingError::MutateFlags {
                        path: path.clone(),
                        reason: format!("read SPW {spw} NUM_CHAN: {source}"),
                    }
                })? as usize;
                spw_nchan_cache.insert(spw, n);
                n
            }
        };
        let corrs = if let Some(cached) = ddid_corrs.get(&ddid) {
            let Some(c) = cached else {
                return Ok(None);
            };
            c.clone()
        } else {
            let resolved = match correlations {
                Some(sel) => {
                    let projs = sel.for_description(ddid)?;
                    let mut out = Vec::with_capacity(projs.len());
                    let mut ok = true;
                    for &p in projs {
                        match p {
                            ClipProjection::Stored(c) => out.push(c),
                            ClipProjection::Stokes(..) => {
                                ok = false;
                                break;
                            }
                        }
                    }
                    ok.then_some(out)
                }
                None => None,
            };
            let list = match resolved {
                Some(list) => list,
                None => {
                    if correlations.is_some() {
                        ddid_corrs.insert(ddid, None);
                        return Ok(None);
                    }
                    // Probe row determines stored correlation count.
                    let Some(buf) = super::tile_scan::PackedBlockBuffers::read(
                        ms.main_table(),
                        cols,
                        &[first.row],
                        &path,
                        &mut flag_session,
                    )?
                    else {
                        return Ok(None);
                    };
                    (0..buf.view().n_corr).collect()
                }
            };
            ddid_corrs.insert(ddid, Some(list.clone()));
            list
        };
        let selected_chans = resolve_spw_channels(spw, n_chan, channel_selections, &path)?;
        let next_chunk = chunk_ids.len();
        let chunk_id = *chunk_ids.entry(first.chunk_key()).or_insert(next_chunk);
        let group_id = metas.len();
        group_ddids.push(ddid);
        for (time_slot, row) in baseline.iter().enumerate() {
            events.push(ScanEvent {
                ms_row: row.row,
                group_id,
                time_slot,
            });
        }
        metas.push(RflagGroupMeta {
            chunk_id,
            ddid,
            field: first.field(),
            spw,
            n_times: baseline.len(),
            corrs,
            selected_chans,
        });
    }
    if events.len() >= 16_384 {
        events.par_sort_unstable_by_key(|ev| ev.ms_row);
    } else {
        events.sort_unstable_by_key(|ev| ev.ms_row);
    }
    Ok(Some(RflagPlan {
        metas,
        events,
        group_ddids,
        n_chunks: chunk_ids.len(),
    }))
}

/// Attempt ascending-row packed tile-scan `rflag`.
/// Returns `Ok(None)` when the request is ineligible and the caller should fall back.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_rflag_tile_scan(
    ms: &mut MeasurementSet,
    cols: PackedVisColumns,
    timed: &[ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    calculate: bool,
    correlations: Option<&RflagCorrelations>,
    direct_persist: bool,
) -> Result<Option<ChangeSet>, FlaggingError> {
    let Some(window_size) = request.rflag_window else {
        return Ok(None);
    };
    if timed.is_empty() {
        return Ok(None);
    }
    // Without extendflags, emitting a row directly from the ring needs all channels
    // so unselected channels aren't overwritten. Fall back when channels are subsetted.
    if !calculate && !request.extendflags && channel_selections.is_some() {
        return Ok(None);
    }
    let path = display_ms_path(ms);
    if !probe_packed_complex32(ms, cols, timed[0].row, &path)? {
        return Ok(None);
    }
    let Some(RflagPlan {
        metas,
        events,
        group_ddids,
        n_chunks,
    }) = build_plan(ms, cols, timed, channel_selections, correlations)?
    else {
        return Ok(None);
    };

    let stats_bytes = metas.iter().fold(0usize, |acc, m| {
        acc.saturating_add(
            m.n_times
                .saturating_mul(m.corrs.len())
                .saturating_mul(std::mem::size_of::<[f64; 4]>()),
        )
    });
    let cache_stats = !calculate && stats_bytes <= MAX_CACHED_SPECTRAL_STATS_BYTES;

    // Pass 1: single ascending sequential scan computing per-chunk histograms
    // and (when Pass 2 will run within budget) caching `(avg_r, avg_i, std_r, std_i)`.
    let mut pass1_states: Vec<Pass1GroupState> = metas
        .iter()
        .map(|m| {
            Pass1GroupState::new(
                RflagGroupMeta {
                    chunk_id: m.chunk_id,
                    ddid: m.ddid,
                    field: m.field,
                    spw: m.spw,
                    n_times: m.n_times,
                    corrs: m.corrs.clone(),
                    selected_chans: m.selected_chans.clone(),
                },
                window_size,
                cache_stats,
            )
        })
        .collect();
    let mut sorted_buf = Vec::new();
    let mut ranges_buf = Vec::new();
    let mut probe_session = casa_tables::TileReadSession::new();
    let block_rows = if let Some(buf) = super::tile_scan::PackedBlockBuffers::read(
        ms.main_table(),
        cols,
        &[timed[0].row],
        &path,
        &mut probe_session,
    )? {
        let v = buf.view();
        adaptive_tile_scan_block_rows(v.n_corr, v.n_chan, cols.subtract.is_some())
    } else {
        let max_c = metas.iter().map(|m| m.corrs.len()).max().unwrap_or(1);
        adaptive_tile_scan_block_rows(max_c, 64, cols.subtract.is_some())
    };
    let ok = visit_packed_blocks_sized(
        ms,
        cols,
        &events,
        &group_ddids,
        block_rows,
        request.cancellation.as_ref(),
        |mapped, block| {
            dispatch_active_groups(
                &mut pass1_states,
                mapped,
                &mut sorted_buf,
                &mut ranges_buf,
                |state, slice| {
                    let mut row_flag_buf = Vec::new();
                    for &(row_slot, ev) in slice {
                        state.push_block_row(ev.time_slot, row_slot, &block, &mut row_flag_buf);
                    }
                },
            );
            Ok(())
        },
    )?;
    if !ok {
        return Ok(None);
    }

    if calculate {
        let mut combined = RFlagHistograms::default();
        for state in pass1_states {
            debug_assert!(
                state.pending.is_empty(),
                "out-of-order rflag pass1 staging not drained"
            );
            merge_rflag_histograms(&mut combined, state.hist);
        }
        let thresholds = combined.into_thresholds(request, true);
        return Ok(Some(ChangeSet {
            rflag_report: Some(thresholds.public_report(request, true)),
            ..ChangeSet::default()
        }));
    }

    let mut chunk_hists: Vec<RFlagHistograms> =
        (0..n_chunks).map(|_| RFlagHistograms::default()).collect();
    let mut cached_by_group: Vec<Vec<[f64; 4]>> = Vec::with_capacity(pass1_states.len());
    for state in pass1_states {
        debug_assert!(
            state.pending.is_empty(),
            "out-of-order rflag pass1 staging not drained"
        );
        merge_rflag_histograms(&mut chunk_hists[state.meta.chunk_id], state.hist);
        cached_by_group.push(state.spectral_stats);
    }
    let chunk_thresholds: Vec<RFlagThresholds> = chunk_hists
        .into_iter()
        .map(|h| h.into_thresholds(request, true).scaled(request, true))
        .collect();
    let buffer_cutoffs: Vec<(f64, f64)> = chunk_thresholds
        .iter()
        .map(RFlagThresholds::representative_pair)
        .collect();

    // Pass 2: single ascending sequential scan applying thresholds + optional extend.
    let mut pass2_states: Vec<Pass2GroupState> = metas
        .into_iter()
        .zip(cached_by_group)
        .map(|(m, stats)| {
            let t = &chunk_thresholds[m.chunk_id];
            Pass2GroupState::new(m, t, request, window_size, stats)
        })
        .collect();
    let ok = visit_packed_blocks_sized(
        ms,
        cols,
        &events,
        &group_ddids,
        block_rows,
        request.cancellation.as_ref(),
        |mapped, block| {
            dispatch_active_groups(
                &mut pass2_states,
                mapped,
                &mut sorted_buf,
                &mut ranges_buf,
                |state, slice| {
                    let mut row_flag_buf = Vec::new();
                    for &(row_slot, ev) in slice {
                        state.push_block_row(
                            ev.time_slot,
                            ev.ms_row,
                            row_slot,
                            &block,
                            &mut row_flag_buf,
                        );
                    }
                },
            );
            Ok(())
        },
    )?;
    if !ok {
        return Ok(None);
    }
    pass2_states
        .par_iter_mut()
        .for_each(Pass2GroupState::finalize_and_extend);

    let mut all_updates = Vec::new();
    let mut changed_samples = 0usize;
    let mut total_samples = 0usize;
    let mut orig_flagged_samples = 0usize;
    for state in pass2_states {
        changed_samples += state.changed_samples;
        total_samples += state.total_samples;
        orig_flagged_samples += state.orig_flagged_samples;
        all_updates.extend(state.updates);
    }
    let mut changes = write_compact_updates(
        ms,
        all_updates,
        changed_samples,
        false,
        direct_persist,
        request.cancellation.as_ref(),
    )?;
    changes.summary = Some(FlagSummary {
        flagged_samples: orig_flagged_samples + changed_samples,
        total_samples,
    });
    changes.thresholds = buffer_cutoffs
        .first()
        .copied()
        .filter(|cutoff| buffer_cutoffs.iter().all(|c| c == cutoff));
    Ok(Some(changes))
}
