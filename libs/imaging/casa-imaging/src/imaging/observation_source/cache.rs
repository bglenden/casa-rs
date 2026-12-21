// SPDX-License-Identifier: LGPL-3.0-or-later
//! Strictly budget-bounded single-run cache of packed read-only visibility
//! blocks, with optional partial-prefix retention and tail resume metadata.

use casa_imaging_operator::PlaneRange;
use casa_imaging_runtime::pass::{DomainProjection, NativeBlock, NativeRowHeader};
use num_complex::Complex32;

/// Reserved bytes for [`BlockCache`]'s traversal directory (covers resident
/// runs and typical waved cube passes without reallocating past admission).
pub(super) const CACHE_ENTRIES_OVERHEAD: u64 = 32 * size_of::<CachedTraversal>() as u64;

/// Key identifying a complete read-only visibility traversal in [`BlockCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CacheKey {
    pub(super) planes: PlaneRange,
    pub(super) restrict: bool,
    pub(super) field_filter: Option<u32>,
}

/// Per-stream cache state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CacheMode {
    Bypass,
    Record,
    Hit { entry: usize, next: usize },
}

/// Snapshot of [`super::ObservationSource`]'s single-run compact block cache.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CacheStats {
    pub(crate) budget_bytes: usize,
    pub(crate) cached_bytes: usize,
    pub(crate) cached_blocks: usize,
    pub(crate) entries: usize,
    pub(crate) hits: usize,
    pub(crate) misses: usize,
    pub(crate) ms_blocks_packed: usize,
    pub(crate) spills: usize,
}

/// Bitwise-exact compact weight storage for a [`CompactBlock`].
enum CompactWeights {
    Uniform(u32),
    PerRow(Box<[u32]>),
    PerRowPol(Box<[u32]>),
    PerChannel(Box<[u32]>),
    Rle {
        values: Box<[u32]>,
        lens: Box<[u32]>,
    },
    Full(Box<[f32]>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WeightPlan {
    Uniform(u32),
    PerRow,
    PerRowPol,
    PerChannel,
    Rle(usize),
    Full,
}

impl WeightPlan {
    fn heap_bytes(self, rows: usize, channels: usize, correlations: usize) -> usize {
        match self {
            Self::Uniform(_) => 0,
            Self::PerRow => rows * size_of::<u32>(),
            Self::PerRowPol => rows * correlations * size_of::<u32>(),
            Self::PerChannel => rows * channels * size_of::<u32>(),
            Self::Rle(runs) => runs * 2 * size_of::<u32>(),
            Self::Full => rows * channels * correlations * size_of::<f32>(),
        }
    }
}

impl CompactWeights {
    fn classify(block: &NativeBlock) -> WeightPlan {
        let rows = block.len();
        let channels = block.channels();
        let correlations = block.correlations();
        let total_cells = rows * channels * correlations;
        if total_cells == 0 {
            return WeightPlan::Uniform(0);
        }
        let first_bits = block.row(0, 0).weights[0].to_bits();
        let (mut uniform, mut per_row, mut per_row_pol, mut per_channel) = (true, true, true, true);
        for row_idx in 0..rows {
            let rw = block.row(0, row_idx).weights;
            let row_first = rw[0].to_bits();
            uniform &= row_first == first_bits;
            for ch in 0..channels {
                let base = ch * correlations;
                let ch_first = rw[base].to_bits();
                per_row &= ch_first == row_first;
                for pol in 0..correlations {
                    let bits = rw[base + pol].to_bits();
                    uniform &= bits == first_bits;
                    per_row &= bits == row_first;
                    per_row_pol &= bits == rw[pol].to_bits();
                    per_channel &= bits == ch_first;
                }
            }
            if !uniform && !per_row && !per_row_pol && !per_channel {
                break;
            }
        }
        if uniform {
            return WeightPlan::Uniform(first_bits);
        }
        if per_row {
            return WeightPlan::PerRow;
        }
        if per_row_pol {
            return WeightPlan::PerRowPol;
        }
        let best_bytes = if per_channel {
            rows * channels * size_of::<u32>()
        } else {
            total_cells * size_of::<f32>()
        };
        let runs = count_weight_runs(block, best_bytes / (2 * size_of::<u32>()));
        if let Some(runs) = runs
            && runs * 2 * size_of::<u32>() < best_bytes
        {
            return WeightPlan::Rle(runs);
        }
        if per_channel {
            WeightPlan::PerChannel
        } else {
            WeightPlan::Full
        }
    }

    fn from_block(block: &NativeBlock, plan: WeightPlan) -> Self {
        let rows = block.len();
        let channels = block.channels();
        let correlations = block.correlations();
        let total_cells = rows * channels * correlations;
        match plan {
            WeightPlan::Uniform(bits) => Self::Uniform(bits),
            WeightPlan::PerRow => {
                let mut out = Vec::with_capacity(rows);
                for row_idx in 0..rows {
                    out.push(block.row(0, row_idx).weights[0].to_bits());
                }
                Self::PerRow(out.into_boxed_slice())
            }
            WeightPlan::PerRowPol => {
                let mut out = Vec::with_capacity(rows * correlations);
                for row_idx in 0..rows {
                    let rw = block.row(0, row_idx).weights;
                    out.extend(rw[..correlations].iter().map(|w| w.to_bits()));
                }
                Self::PerRowPol(out.into_boxed_slice())
            }
            WeightPlan::PerChannel => {
                let mut out = Vec::with_capacity(rows * channels);
                for row_idx in 0..rows {
                    let rw = block.row(0, row_idx).weights;
                    for ch in 0..channels {
                        out.push(rw[ch * correlations].to_bits());
                    }
                }
                Self::PerChannel(out.into_boxed_slice())
            }
            WeightPlan::Rle(runs) => {
                let mut values = Vec::with_capacity(runs);
                let mut lens = Vec::with_capacity(runs);
                let mut cur_bits = block.row(0, 0).weights[0].to_bits();
                let mut cur_len = 0u32;
                for row_idx in 0..rows {
                    for &w in block.row(0, row_idx).weights {
                        let bits = w.to_bits();
                        if cur_len > 0 && (bits != cur_bits || cur_len == u32::MAX) {
                            values.push(cur_bits);
                            lens.push(cur_len);
                            cur_bits = bits;
                            cur_len = 1;
                        } else {
                            cur_bits = bits;
                            cur_len += 1;
                        }
                    }
                }
                if cur_len > 0 {
                    values.push(cur_bits);
                    lens.push(cur_len);
                }
                Self::Rle {
                    values: values.into_boxed_slice(),
                    lens: lens.into_boxed_slice(),
                }
            }
            WeightPlan::Full => {
                let mut out = Vec::with_capacity(total_cells);
                for row_idx in 0..rows {
                    out.extend_from_slice(block.row(0, row_idx).weights);
                }
                Self::Full(out.into_boxed_slice())
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Uniform(_) => 0,
            Self::PerRow(w) | Self::PerRowPol(w) | Self::PerChannel(w) => {
                w.len() * size_of::<u32>()
            }
            Self::Rle { values, lens } => (values.len() + lens.len()) * size_of::<u32>(),
            Self::Full(w) => w.len() * size_of::<f32>(),
        }
    }
}

fn count_weight_runs(block: &NativeBlock, limit: usize) -> Option<usize> {
    if limit == 0 {
        return None;
    }
    let mut runs = 0usize;
    let mut cur_bits = 0u32;
    let mut cur_len = 0u32;
    for row_idx in 0..block.len() {
        for &w in block.row(0, row_idx).weights {
            let bits = w.to_bits();
            if cur_len == 0 {
                cur_bits = bits;
                cur_len = 1;
                runs = 1;
            } else if bits == cur_bits && cur_len < u32::MAX {
                cur_len += 1;
            } else {
                runs += 1;
                if runs >= limit {
                    return None;
                }
                cur_bits = bits;
                cur_len = 1;
            }
        }
    }
    Some(runs)
}

/// Exact-sized compact representation of a read-only [`NativeBlock`].
pub(super) struct CompactBlock {
    partition: u32,
    domains: usize,
    channel_indices: Box<[u32]>,
    correlation_indices: Box<[u32]>,
    rows: Box<[NativeRowHeader]>,
    projections: Box<[DomainProjection]>,
    freq_spectra: Box<[f64]>,
    freq_run_lens: Box<[u32]>,
    values: Box<[Complex32]>,
    weights: CompactWeights,
    flags_bits: Box<[u64]>,
}

impl CompactBlock {
    fn count_freq_runs(block: &NativeBlock) -> usize {
        let mut runs = 0usize;
        let mut prev: Option<&[f64]> = None;
        for row in 0..block.len() {
            let freqs = block.row(0, row).frequencies_hz;
            if prev != Some(freqs) {
                runs += 1;
                prev = Some(freqs);
            }
        }
        runs
    }

    #[cfg(test)]
    pub(super) fn estimate_bytes(block: &NativeBlock) -> usize {
        Self::estimate_bytes_with_plan(block).0
    }

    fn estimate_bytes_with_plan(block: &NativeBlock) -> (usize, WeightPlan) {
        let rows = block.len();
        let domains = block.domains();
        let channels = block.channels();
        let correlations = block.correlations();
        let total_cells = rows * channels * correlations;
        let runs = Self::count_freq_runs(block);
        let plan = CompactWeights::classify(block);
        let weight_bytes = plan.heap_bytes(rows, channels, correlations);
        let bytes = channels * size_of::<u32>()
            + correlations * size_of::<u32>()
            + rows * size_of::<NativeRowHeader>()
            + rows * domains * size_of::<DomainProjection>()
            + runs * channels * size_of::<f64>()
            + runs * size_of::<u32>()
            + total_cells * size_of::<Complex32>()
            + weight_bytes
            + total_cells.div_ceil(64) * size_of::<u64>();
        (bytes, plan)
    }

    fn heap_bytes(&self) -> usize {
        self.channel_indices.len() * size_of::<u32>()
            + self.correlation_indices.len() * size_of::<u32>()
            + self.rows.len() * size_of::<NativeRowHeader>()
            + self.projections.len() * size_of::<DomainProjection>()
            + self.freq_spectra.len() * size_of::<f64>()
            + self.freq_run_lens.len() * size_of::<u32>()
            + self.values.len() * size_of::<Complex32>()
            + self.weights.heap_bytes()
            + self.flags_bits.len() * size_of::<u64>()
    }

    #[cfg(test)]
    fn from_block(block: &NativeBlock) -> Self {
        let plan = CompactWeights::classify(block);
        Self::from_block_with_plan(block, plan)
    }

    fn from_block_with_plan(block: &NativeBlock, weight_plan: WeightPlan) -> Self {
        let rows_len = block.len();
        let domains = block.domains();
        let channels = block.channels();
        let correlations = block.correlations();
        let cells_per_row = channels * correlations;
        let total_cells = rows_len * cells_per_row;
        let runs = Self::count_freq_runs(block);
        let mut rows = Vec::with_capacity(rows_len);
        let mut projections = Vec::with_capacity(rows_len * domains);
        let mut freq_spectra = Vec::with_capacity(runs * channels);
        let mut freq_run_lens = Vec::with_capacity(runs);
        let mut values = Vec::with_capacity(total_cells);
        let mut flags_bits = vec![0u64; total_cells.div_ceil(64)];
        let mut prev_freqs: Option<&[f64]> = None;
        for row_idx in 0..rows_len {
            let header = *block.header(row_idx);
            let row0 = block.row(0, row_idx);
            if prev_freqs == Some(row0.frequencies_hz) {
                *freq_run_lens.last_mut().expect("active frequency run") += 1;
            } else {
                freq_spectra.extend_from_slice(row0.frequencies_hz);
                freq_run_lens.push(1);
                prev_freqs = Some(row0.frequencies_hz);
            }
            for domain in 0..domains {
                let projected = block.row(domain, row_idx);
                projections.push(DomainProjection {
                    row_flag: false,
                    uvw_m: projected.uvw_m,
                    phase_shift_m: projected.phase_shift_m,
                    pointing_offset_rad: projected.pointing_offset_rad,
                });
            }
            rows.push(header);
            values.extend_from_slice(row0.values);
            pack_bits(row0.flags, &mut flags_bits, row_idx * cells_per_row);
        }
        Self {
            partition: block.partition(),
            domains,
            channel_indices: block.channel_indices().to_vec().into_boxed_slice(),
            correlation_indices: block.correlation_indices().to_vec().into_boxed_slice(),
            rows: rows.into_boxed_slice(),
            projections: projections.into_boxed_slice(),
            freq_spectra: freq_spectra.into_boxed_slice(),
            freq_run_lens: freq_run_lens.into_boxed_slice(),
            values: values.into_boxed_slice(),
            weights: CompactWeights::from_block(block, weight_plan),
            flags_bits: flags_bits.into_boxed_slice(),
        }
    }

    pub(super) fn replay_into(&self, out: &mut NativeBlock) {
        out.reset(
            self.domains,
            &self.channel_indices,
            &self.correlation_indices,
        );
        out.set_partition(self.partition);
        if let CompactWeights::Full(weights) = &self.weights {
            out.extend_rows_bulk(
                &self.rows,
                &self.projections,
                (&self.freq_spectra, &self.freq_run_lens),
                (&self.values, weights),
                |flags| unpack_bits_onto_zeroed(&self.flags_bits, flags),
            );
            return;
        }
        let channels = self.channel_indices.len();
        let correlations = self.correlation_indices.len();
        let cells_per_row = channels * correlations;
        let mut run_idx = 0usize;
        let mut run_rem = 0usize;
        let mut rle_idx = 0usize;
        let mut rle_rem = 0usize;
        for (row_idx, &header) in self.rows.iter().enumerate() {
            while run_rem == 0 {
                run_rem = self.freq_run_lens[run_idx] as usize;
                if run_rem == 0 {
                    run_idx += 1;
                }
            }
            let freqs = &self.freq_spectra[run_idx * channels..(run_idx + 1) * channels];
            run_rem -= 1;
            if run_rem == 0 {
                run_idx += 1;
            }
            let proj = &self.projections[row_idx * self.domains..(row_idx + 1) * self.domains];
            let vals = &self.values[row_idx * cells_per_row..(row_idx + 1) * cells_per_row];
            out.push_row_with(header, proj, freqs, |values_out, weights_out, flags_out| {
                values_out.copy_from_slice(vals);
                match &self.weights {
                    CompactWeights::Uniform(bits) => weights_out.fill(f32::from_bits(*bits)),
                    CompactWeights::PerRow(rows) => weights_out.fill(f32::from_bits(rows[row_idx])),
                    CompactWeights::PerRowPol(row_pol) => {
                        let src = &row_pol[row_idx * correlations..(row_idx + 1) * correlations];
                        for (dst, &bits) in weights_out[..correlations].iter_mut().zip(src) {
                            *dst = f32::from_bits(bits);
                        }
                        let mut filled = correlations;
                        while filled < cells_per_row {
                            let take = filled.min(cells_per_row - filled);
                            weights_out.copy_within(0..take, filled);
                            filled += take;
                        }
                    }
                    CompactWeights::PerChannel(per_ch) => {
                        let src = &per_ch[row_idx * channels..(row_idx + 1) * channels];
                        for (dst, &bits) in weights_out.chunks_exact_mut(correlations).zip(src) {
                            dst.fill(f32::from_bits(bits));
                        }
                    }
                    CompactWeights::Rle { values, lens } => {
                        let mut dst = weights_out;
                        while !dst.is_empty() {
                            while rle_rem == 0 {
                                rle_rem = lens[rle_idx] as usize;
                                if rle_rem == 0 {
                                    rle_idx += 1;
                                }
                            }
                            let take = rle_rem.min(dst.len());
                            dst[..take].fill(f32::from_bits(values[rle_idx]));
                            dst = &mut dst[take..];
                            rle_rem -= take;
                            if rle_rem == 0 {
                                rle_idx += 1;
                            }
                        }
                    }
                    CompactWeights::Full(_) => unreachable!("handled above"),
                }
                unpack_bits_range_onto_zeroed(&self.flags_bits, row_idx * cells_per_row, flags_out);
                Ok::<_, std::convert::Infallible>(())
            })
            .unwrap_or_else(|never| match never {});
        }
    }
}

const BYTE_FLAGS: [[bool; 8]; 256] = {
    let mut table = [[false; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[byte][bit] = (byte & (1 << bit)) != 0;
            bit += 1;
        }
        byte += 1;
    }
    table
};

fn pack_bits(flags: &[bool], words: &mut [u64], start_bit: usize) {
    let mut bit = start_bit;
    let mut remaining = flags;
    while !remaining.is_empty() {
        let word_index = bit >> 6;
        let shift = bit & 63;
        let take = (64 - shift).min(remaining.len());
        let mut mask = 0u64;
        for (offset, &flag) in remaining[..take].iter().enumerate() {
            if flag {
                mask |= 1u64 << offset;
            }
        }
        words[word_index] |= mask << shift;
        bit += take;
        remaining = &remaining[take..];
    }
}

/// Unpack `out.len()` LSB-first flag bits starting at `start_bit` of `words`
/// into `out`, which the caller guarantees is initialized to `false`.
fn unpack_bits_range_onto_zeroed(words: &[u64], start_bit: usize, out: &mut [bool]) {
    let shift = start_bit & 63;
    if shift == 0 {
        unpack_bits_onto_zeroed(&words[start_bit >> 6..], out);
        return;
    }
    let mut bit = start_bit;
    let mut rem = out;
    while !rem.is_empty() {
        let word_idx = bit >> 6;
        let bit_off = bit & 63;
        let take = (64 - bit_off).min(rem.len());
        let shifted = words[word_idx] >> bit_off;
        let masked = if take == 64 {
            shifted
        } else {
            shifted & ((1u64 << take) - 1)
        };
        if masked != 0 {
            let bytes = masked.to_le_bytes();
            let mut dst = &mut rem[..take];
            for byte in bytes {
                if dst.is_empty() {
                    break;
                }
                let n = dst.len().min(8);
                dst[..n].copy_from_slice(&BYTE_FLAGS[byte as usize][..n]);
                dst = &mut dst[n..];
            }
        }
        bit += take;
        rem = &mut rem[take..];
    }
}

/// Unpack `out.len()` LSB-first flag bits starting at bit 0 of `words` into
/// `out`, which the caller guarantees is initialized to `false`.
fn unpack_bits_onto_zeroed(words: &[u64], out: &mut [bool]) {
    let (full_out, tail_out) = out.as_chunks_mut::<64>();
    for (&word, dst) in words[..full_out.len()].iter().zip(full_out.iter_mut()) {
        if word == 0 {
            continue;
        }
        if word == u64::MAX {
            dst.fill(true);
        } else {
            let bytes = word.to_le_bytes();
            let (dst8s, _) = dst.as_chunks_mut::<8>();
            for (byte, dst8) in bytes.into_iter().zip(dst8s.iter_mut()) {
                *dst8 = BYTE_FLAGS[byte as usize];
            }
        }
    }
    if !tail_out.is_empty() {
        let tail = words[full_out.len()];
        if tail == 0 {
            return;
        }
        if tail == u64::MAX {
            tail_out.fill(true);
            return;
        }
        let bytes = tail.to_le_bytes();
        let mut rem = tail_out;
        for byte in bytes {
            if rem.is_empty() {
                break;
            }
            let take = rem.len().min(8);
            rem[..take].copy_from_slice(&BYTE_FLAGS[byte as usize][..take]);
            rem = &mut rem[take..];
        }
    }
}

/// Exact position where a partial cached prefix ends and tail streaming resumes.
#[derive(Clone, Debug)]
pub(super) struct ResumePoint {
    pub(super) window_index: usize,
    pub(super) after_time_s: Option<f64>,
    pub(super) field_rows: Vec<u64>,
}

struct CachedTraversal {
    key: CacheKey,
    blocks: Vec<CompactBlock>,
    bytes: usize,
    resume: Option<ResumePoint>,
}

/// Strictly budget-bounded single-run cache of packed read-only [`CompactBlock`]s.
pub(super) struct BlockCache {
    budget_bytes: usize,
    allow_partial: bool,
    max_resume_bytes: usize,
    partial_stopped: bool,
    entries: Vec<CachedTraversal>,
    recording: Option<CachedTraversal>,
    pub(super) hits: usize,
    pub(super) misses: usize,
    pub(super) ms_blocks_packed: usize,
    spills: usize,
    replay_time: std::time::Duration,
}

impl BlockCache {
    #[cfg(test)]
    pub(super) fn new(budget_bytes: usize) -> Self {
        Self::with_policy(budget_bytes, false, 0)
    }

    pub(super) fn with_policy(
        budget_bytes: usize,
        allow_partial: bool,
        max_resume_bytes: usize,
    ) -> Self {
        Self {
            budget_bytes,
            allow_partial,
            max_resume_bytes,
            partial_stopped: false,
            entries: Vec::new(),
            recording: None,
            hits: 0,
            misses: 0,
            ms_blocks_packed: 0,
            spills: 0,
            replay_time: std::time::Duration::ZERO,
        }
    }

    pub(super) fn note_replay(&mut self, elapsed: std::time::Duration) {
        self.replay_time += elapsed;
    }

    fn note_spill(&mut self, reason: &'static str, projected_bytes: usize) {
        self.spills += 1;
        tracing::trace!(
            reason,
            projected_bytes,
            budget_bytes = self.budget_bytes,
            cached_bytes = self.used_bytes(),
            spills = self.spills,
            "visibility block cache spill"
        );
    }

    fn entries_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<CachedTraversal>()
            + self.entries.iter().map(|entry| entry.bytes).sum::<usize>()
    }

    fn used_bytes(&self) -> usize {
        self.entries_bytes() + self.recording.as_ref().map_or(0, |rec| rec.bytes)
    }

    pub(super) fn find(&self, key: CacheKey) -> Option<usize> {
        self.entries.iter().position(|entry| entry.key == key)
    }

    pub(super) fn get_block(&self, entry: usize, index: usize) -> Option<&CompactBlock> {
        self.entries.get(entry)?.blocks.get(index)
    }

    pub(super) fn entry_resume(&self, entry: usize) -> Option<&ResumePoint> {
        self.entries.get(entry)?.resume.as_ref()
    }

    pub(super) fn has_pending_recording(&self) -> bool {
        self.recording.is_some()
    }

    pub(super) fn set_recording_resume(
        &mut self,
        window_index: usize,
        after_time_s: Option<f64>,
        field_rows: &[u64],
    ) {
        if !self.allow_partial || self.partial_stopped {
            return;
        }
        let Some(rec) = self.recording.as_mut() else {
            return;
        };
        if let Some(resume) = rec.resume.as_mut() {
            resume.window_index = window_index;
            resume.after_time_s = after_time_s;
            resume.field_rows.clear();
            resume.field_rows.extend_from_slice(field_rows);
        } else {
            let mut copy = Vec::new();
            copy.reserve_exact(field_rows.len());
            copy.extend_from_slice(field_rows);
            rec.bytes = rec.bytes.saturating_add(copy.capacity() * size_of::<u64>());
            rec.resume = Some(ResumePoint {
                window_index,
                after_time_s,
                field_rows: copy,
            });
        }
    }

    fn entries_commit_peak(&self) -> usize {
        if self.entries.len() == self.entries.capacity() {
            (self.entries.capacity() + 1) * size_of::<CachedTraversal>()
        } else {
            0
        }
    }

    pub(super) fn begin_recording(&mut self, key: CacheKey) -> bool {
        self.abort_recording();
        if self.budget_bytes == 0 {
            return false;
        }
        let entries_peak = self.entries_commit_peak();
        let projected = self.entries_bytes().saturating_add(entries_peak);
        if projected > self.budget_bytes {
            if !self.allow_partial {
                self.note_spill("entries_capacity", projected);
            }
            return false;
        }
        self.recording = Some(CachedTraversal {
            key,
            blocks: Vec::new(),
            bytes: 0,
            resume: None,
        });
        true
    }

    pub(super) fn record_block(&mut self, block: &NativeBlock) -> bool {
        if self.partial_stopped {
            return false;
        }
        let Some(rec) = self.recording.as_ref() else {
            return false;
        };
        if block.len() > u32::MAX as usize {
            self.abort_recording();
            self.note_spill("row_count_overflow", 0);
            return false;
        }
        let (need, weight_plan) = CompactBlock::estimate_bytes_with_plan(block);
        let needs_grow = rec.blocks.len() == rec.blocks.capacity();
        let vec_peak = if needs_grow {
            (rec.blocks.capacity() + 1) * size_of::<CompactBlock>()
        } else {
            0
        };
        let resume_reserve = if self.allow_partial && rec.resume.is_none() {
            self.max_resume_bytes
        } else {
            0
        };
        let projected = self
            .entries_bytes()
            .saturating_add(self.entries_commit_peak())
            .saturating_add(rec.bytes)
            .saturating_add(need)
            .saturating_add(vec_peak)
            .saturating_add(resume_reserve);
        if projected > self.budget_bytes {
            if self.allow_partial {
                if rec.blocks.is_empty() {
                    self.abort_recording();
                } else {
                    self.partial_stopped = true;
                }
            } else {
                self.abort_recording();
                self.note_spill("block_budget", projected);
            }
            return false;
        }
        let rec = self.recording.as_mut().expect("checked recording");
        if needs_grow {
            let before = rec.blocks.capacity();
            rec.blocks.reserve_exact(1);
            let added = rec.blocks.capacity().saturating_sub(before) * size_of::<CompactBlock>();
            rec.bytes = rec.bytes.saturating_add(added);
        }
        let compact = CompactBlock::from_block_with_plan(block, weight_plan);
        let actual = compact.heap_bytes();
        debug_assert_eq!(actual, need);
        rec.blocks.push(compact);
        rec.bytes = rec.bytes.saturating_add(actual);
        true
    }

    pub(super) fn finish_recording(&mut self) {
        let was_partial = self.partial_stopped;
        self.partial_stopped = false;
        let Some(mut rec) = self.recording.take() else {
            return;
        };
        if was_partial && rec.blocks.is_empty() {
            return;
        }
        if !was_partial && let Some(resume) = rec.resume.take() {
            rec.bytes = rec
                .bytes
                .saturating_sub(resume.field_rows.capacity() * size_of::<u64>());
        }
        if self.entries.len() == self.entries.capacity() {
            let peak = self.entries_commit_peak();
            let projected = self
                .entries_bytes()
                .saturating_add(rec.bytes)
                .saturating_add(peak);
            if projected > self.budget_bytes {
                if !self.allow_partial {
                    self.note_spill("commit_entries_capacity", projected);
                }
                return;
            }
            self.entries.reserve_exact(1);
        }
        let cached_blocks = rec.blocks.len();
        let cached_bytes = rec.bytes;
        self.entries.push(rec);
        tracing::trace!(
            cached_blocks,
            cached_bytes,
            partial = was_partial,
            total_cached_bytes = self.used_bytes(),
            budget_bytes = self.budget_bytes,
            entries = self.entries.len(),
            hits = self.hits,
            misses = self.misses,
            spills = self.spills,
            ms_blocks_packed = self.ms_blocks_packed,
            "visibility block cache populated"
        );
    }

    pub(super) fn abort_recording(&mut self) {
        self.partial_stopped = false;
        self.recording = None;
    }

    pub(super) fn clear(&mut self) {
        if !self.entries.is_empty() || self.recording.is_some() {
            tracing::trace!(
                cleared_entries = self.entries.len(),
                cleared_bytes = self.used_bytes(),
                "visibility block cache cleared"
            );
        }
        self.partial_stopped = false;
        self.recording = None;
        self.entries = Vec::new();
    }

    pub(super) fn log_summary(&self) {
        if self.budget_bytes == 0 && self.hits == 0 && self.misses == 0 && self.spills == 0 {
            return;
        }
        let cached_blocks: usize = self.entries.iter().map(|entry| entry.blocks.len()).sum();
        tracing::info!(
            budget_bytes = self.budget_bytes,
            cached_bytes = self.used_bytes(),
            cached_blocks,
            entries = self.entries.len(),
            hits = self.hits,
            misses = self.misses,
            spills = self.spills,
            ms_blocks_packed = self.ms_blocks_packed,
            replay_seconds = self.replay_time.as_secs_f64(),
            "visibility block cache summary"
        );
    }

    #[cfg(test)]
    pub(super) fn stats(&self) -> CacheStats {
        CacheStats {
            budget_bytes: self.budget_bytes,
            cached_bytes: self.used_bytes(),
            cached_blocks: self.entries.iter().map(|entry| entry.blocks.len()).sum(),
            entries: self.entries.len(),
            hits: self.hits,
            misses: self.misses,
            ms_blocks_packed: self.ms_blocks_packed,
            spills: self.spills,
        }
    }
}

#[cfg(test)]
mod tests {
    use casa_imaging_operator::RowContext;
    use casa_imaging_runtime::pass::{BlockShape, RowAddress};

    use super::super::admission::{compact_partition_upper_bound, select_cache_budget};
    use super::*;

    fn sample_block(
        rows: usize,
        channels: usize,
        correlations: usize,
        domains: usize,
    ) -> NativeBlock {
        let shape = BlockShape {
            rows,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
            correlations,
            domains,
        };
        let mut block = NativeBlock::with_capacity(shape);
        let chan_idx = (0..channels as u32).collect::<Vec<_>>();
        let corr_idx = (0..correlations as u32).collect::<Vec<_>>();
        block.reset(domains, &chan_idx, &corr_idx);
        block.set_partition(3);
        let cells = channels * correlations;
        for row in 0..rows {
            let time_group = row / 2;
            let freqs = (0..channels)
                .map(|c| 1.0e9 + time_group as f64 * 1.0e6 + c as f64 * 1.0e4)
                .collect::<Vec<_>>();
            let values = (0..cells)
                .map(|c| Complex32::new((row * cells + c) as f32, -(c as f32)))
                .collect::<Vec<_>>();
            let weights = (0..cells)
                .map(|c| 0.5 + (row + c) as f32)
                .collect::<Vec<_>>();
            let flags = (0..cells)
                .map(|c| (row * 7 + c) % 5 == 0)
                .collect::<Vec<_>>();
            let projs = (0..domains)
                .map(|d| DomainProjection {
                    row_flag: false,
                    uvw_m: [row as f64, d as f64 + 0.5, -1.25],
                    phase_shift_m: 0.125 * d as f64,
                    pointing_offset_rad: [0.01 * row as f64, -0.02 * d as f64],
                })
                .collect::<Vec<_>>();
            let header = NativeRowHeader {
                selection_centres_hz: Some([freqs[0], freqs[channels.min(2) - 1]]),
                row_flag: row % 3 == 0,
                context: RowContext {
                    native_frequency_ratio: 1.0 + row as f64 * 1e-5,
                    original_uvw_m: Some([row as f64, 2.0, 3.0]),
                    time_s: time_group as f64,
                    antennas: [0, row as u32 + 1],
                    antenna_types: [0, 1],
                    parallactic_angle_rad: [0.1, 0.2],
                    field: 1,
                    spectral_window: 2,
                },
                field_row: row as u64,
                address: RowAddress::UNADDRESSED,
            };
            block.push_row(header, &projs, &freqs, &values, &weights, &flags);
        }
        block
    }

    fn assert_block_bitwise_equal(original: &NativeBlock, replayed: &NativeBlock) {
        assert_eq!(replayed.partition(), original.partition());
        assert_eq!(replayed.len(), original.len());
        assert_eq!(replayed.domains(), original.domains());
        assert_eq!(replayed.channel_indices(), original.channel_indices());
        assert_eq!(
            replayed.correlation_indices(),
            original.correlation_indices()
        );
        for row in 0..original.len() {
            let (oh, rh) = (original.header(row), replayed.header(row));
            assert_eq!(rh.field_row, oh.field_row);
            assert_eq!(rh.row_flag, oh.row_flag);
            assert_eq!(rh.address, oh.address);
            assert_eq!(
                rh.selection_centres_hz.map(|s| s.map(f64::to_bits)),
                oh.selection_centres_hz.map(|s| s.map(f64::to_bits))
            );
            assert_eq!(rh.context.time_s.to_bits(), oh.context.time_s.to_bits());
            assert_eq!(rh.context.antennas, oh.context.antennas);
            assert_eq!(rh.context.antenna_types, oh.context.antenna_types);
            assert_eq!(
                rh.context.native_frequency_ratio.to_bits(),
                oh.context.native_frequency_ratio.to_bits()
            );
            assert_eq!(
                rh.context.original_uvw_m.map(|v| v.map(f64::to_bits)),
                oh.context.original_uvw_m.map(|v| v.map(f64::to_bits))
            );
            assert_eq!(
                rh.context.parallactic_angle_rad.map(f64::to_bits),
                oh.context.parallactic_angle_rad.map(f64::to_bits)
            );
            assert_eq!(rh.context.field, oh.context.field);
            assert_eq!(rh.context.spectral_window, oh.context.spectral_window);
            for domain in 0..original.domains() {
                let (a, b) = (original.row(domain, row), replayed.row(domain, row));
                assert_eq!(
                    a.uvw_m.map(f64::to_bits),
                    b.uvw_m.map(f64::to_bits),
                    "row {row} domain {domain}"
                );
                assert_eq!(a.phase_shift_m.to_bits(), b.phase_shift_m.to_bits());
                assert_eq!(
                    a.pointing_offset_rad.map(f64::to_bits),
                    b.pointing_offset_rad.map(f64::to_bits)
                );
                assert_eq!(
                    a.frequencies_hz
                        .iter()
                        .copied()
                        .map(f64::to_bits)
                        .collect::<Vec<_>>(),
                    b.frequencies_hz
                        .iter()
                        .copied()
                        .map(f64::to_bits)
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    a.values
                        .iter()
                        .map(|v| (v.re.to_bits(), v.im.to_bits()))
                        .collect::<Vec<_>>(),
                    b.values
                        .iter()
                        .map(|v| (v.re.to_bits(), v.im.to_bits()))
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    a.weights
                        .iter()
                        .copied()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>(),
                    b.weights
                        .iter()
                        .copied()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>()
                );
                assert_eq!(a.flags, b.flags);
                assert_eq!(a.row_flag, b.row_flag);
            }
        }
    }

    fn build_run_pattern_block(
        run_lengths: &[usize],
        channels: usize,
        correlations: usize,
    ) -> (NativeBlock, BlockShape) {
        let total_rows: usize = run_lengths.iter().sum();
        let cells = channels * correlations;
        let shape = BlockShape {
            rows: total_rows,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
            correlations,
            domains: 2,
        };
        let mut block = NativeBlock::with_capacity(shape);
        let chan_idx = (0..channels as u32).collect::<Vec<_>>();
        let corr_idx = (0..correlations as u32).collect::<Vec<_>>();
        block.reset(2, &chan_idx, &corr_idx);
        block.set_partition(7);
        let mut row_idx = 0usize;
        for (run_idx, &run_len) in run_lengths.iter().enumerate() {
            let freqs = (0..channels)
                .map(|c| 2.0e9 + run_idx as f64 * 5.0e6 + c as f64 * 1.25e4)
                .collect::<Vec<_>>();
            for local in 0..run_len {
                let values = (0..cells)
                    .map(|c| {
                        if row_idx == 0 && c == 0 {
                            Complex32::new(f32::from_bits(0x7fc0_1234), -0.0)
                        } else {
                            Complex32::new((row_idx * cells + c) as f32, -(c as f32))
                        }
                    })
                    .collect::<Vec<_>>();
                let weights = (0..cells)
                    .map(|c| {
                        if c % 11 == 0 {
                            -0.0
                        } else {
                            0.25 + (row_idx + c) as f32
                        }
                    })
                    .collect::<Vec<_>>();
                let flags = (0..cells)
                    .map(|c| match (row_idx * cells + c) / 64 {
                        0 => false,
                        1 => true,
                        2 => false,
                        3 => true,
                        _ => ((row_idx * 13 + c * 7) & 3) == 1,
                    })
                    .collect::<Vec<_>>();
                let projs = (0..2)
                    .map(|d| DomainProjection {
                        row_flag: false,
                        uvw_m: [row_idx as f64, d as f64 + 0.5, -1.25],
                        phase_shift_m: 0.125 * d as f64,
                        pointing_offset_rad: [0.01 * row_idx as f64, -0.02 * d as f64],
                    })
                    .collect::<Vec<_>>();
                let header = NativeRowHeader {
                    selection_centres_hz: Some([freqs[0], freqs[channels.min(2) - 1]]),
                    row_flag: local % 4 == 0,
                    context: RowContext {
                        native_frequency_ratio: 1.0 + row_idx as f64 * 1e-6,
                        original_uvw_m: Some([row_idx as f64, 2.0, 3.0]),
                        time_s: run_idx as f64,
                        antennas: [0, (total_rows - row_idx) as u32],
                        antenna_types: [0, 1],
                        parallactic_angle_rad: [0.1, 0.2],
                        field: run_idx as u32,
                        spectral_window: 2,
                    },
                    field_row: row_idx as u64,
                    address: RowAddress {
                        physical_row: row_idx as u64,
                        data_description: 1,
                    },
                };
                block.push_row(header, &projs, &freqs, &values, &weights, &flags);
                row_idx += 1;
            }
        }
        (block, shape)
    }

    fn dirty_block_like(template: &NativeBlock, shape: BlockShape) -> NativeBlock {
        let mut dst = NativeBlock::with_capacity(shape);
        let channels = template.channels();
        let cells = channels * template.correlations();
        dst.reset(
            template.domains(),
            template.channel_indices(),
            template.correlation_indices(),
        );
        dst.set_partition(99);
        let dirty_projs = vec![
            DomainProjection {
                row_flag: false,
                uvw_m: [9.0; 3],
                phase_shift_m: 9.0,
                pointing_offset_rad: [9.0; 2],
            };
            template.domains()
        ];
        for r in 0..template.len() {
            dst.push_row(
                *template.header(r),
                &dirty_projs,
                &vec![9.0; channels],
                &vec![Complex32::new(9.0, 9.0); cells],
                &vec![9.0; cells],
                &vec![true; cells],
            );
        }
        dst.order_rows_by_baseline();
        dst
    }

    #[test]
    fn compact_block_round_trips_unaligned_flags_and_counts_exact_bytes() {
        let original = sample_block(5, 17, 2, 2);
        let compact = CompactBlock::from_block(&original);
        assert_eq!(
            compact.heap_bytes(),
            CompactBlock::estimate_bytes(&original)
        );
        assert_eq!(compact.freq_run_lens.as_ref(), &[2, 2, 1]);
        let shape = BlockShape {
            rows: 5,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(17),
            correlations: 2,
            domains: 2,
        };
        let mut replayed = NativeBlock::with_capacity(shape);
        compact.replay_into(&mut replayed);
        assert_block_bitwise_equal(&original, &replayed);
        assert!(replayed.capacity_bytes() <= shape.bytes());
        assert!(
            compact.heap_bytes() as u64
                <= compact_partition_upper_bound(3, 2, 17, 2, 2, 3, 0.0, 0, true, false)
        );

        let run_lengths = [1usize, 5, 2, 11];
        for &(channels, correlations) in &[(16usize, 4usize), (17, 2), (7, 3), (3, 1)] {
            let (block, case_shape) = build_run_pattern_block(&run_lengths, channels, correlations);
            let compact = CompactBlock::from_block(&block);
            assert_eq!(compact.heap_bytes(), CompactBlock::estimate_bytes(&block));
            assert_eq!(compact.freq_run_lens.as_ref(), &[1, 5, 2, 11]);
            let mut dst = dirty_block_like(&block, case_shape);
            compact.replay_into(&mut dst);
            assert_eq!(dst.ordered_row(1), 1, "replay clears locality order");
            assert_block_bitwise_equal(&block, &dst);
            assert!(dst.capacity_bytes() <= case_shape.bytes());
        }
    }

    #[test]
    fn unpack_bits_onto_zeroed_matches_pack_across_word_boundaries() {
        for len in [0usize, 1, 7, 8, 9, 63, 64, 65, 127, 128, 129, 255] {
            for pattern in 0..3 {
                let flags: Vec<bool> = (0..len)
                    .map(|i| match pattern {
                        0 => false,
                        1 => true,
                        _ => (i * 5 + i / 7) % 3 == 0,
                    })
                    .collect();
                let mut words = vec![0u64; len.div_ceil(64)];
                pack_bits(&flags, &mut words, 0);
                let mut unpacked = vec![false; len];
                unpack_bits_onto_zeroed(&words, &mut unpacked);
                assert_eq!(unpacked, flags, "len={len} pattern={pattern}");
            }
        }
    }

    #[test]
    fn block_cache_spills_cleanly_when_over_budget_without_partial_entry() {
        let block = sample_block(4, 9, 2, 1);
        let one_block = CompactBlock::estimate_bytes(&block);
        let key = CacheKey {
            planes: PlaneRange::new(0, 1),
            restrict: false,
            field_filter: None,
        };
        let tight = size_of::<CachedTraversal>() + one_block + size_of::<CompactBlock>() * 2;
        let mut cache = BlockCache::new(tight);
        assert!(cache.begin_recording(key));
        assert!(cache.record_block(&block));
        assert!(cache.used_bytes() <= tight);
        assert!(!cache.record_block(&block));
        assert_eq!(cache.stats().spills, 1);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().cached_blocks, 0);
        assert!(cache.find(key).is_none());
    }

    #[test]
    fn block_cache_retains_prefix_and_resume_when_partial_enabled() {
        let block = sample_block(4, 9, 2, 1);
        let one_block = CompactBlock::estimate_bytes(&block);
        let resume_bytes = 4 * size_of::<u64>();
        let budget = size_of::<CachedTraversal>()
            + 2 * one_block
            + 3 * size_of::<CompactBlock>()
            + resume_bytes;
        let key = CacheKey {
            planes: PlaneRange::new(0, 1),
            restrict: false,
            field_filter: None,
        };
        let mut cache = BlockCache::with_policy(budget, true, resume_bytes);
        assert!(cache.begin_recording(key));
        assert!(cache.record_block(&block));
        cache.set_recording_resume(0, Some(10.0), &[4, 0, 0, 0]);
        assert!(cache.record_block(&block));
        cache.set_recording_resume(0, Some(20.0), &[8, 0, 0, 0]);
        assert!(!cache.record_block(&block));
        assert!(cache.has_pending_recording());
        cache.finish_recording();
        let stats = cache.stats();
        assert_eq!(stats.spills, 0);
        assert_eq!(stats.entries, 1);
        assert_eq!(stats.cached_blocks, 2);
        assert!(stats.cached_bytes <= budget);
        let entry = cache.find(key).expect("partial entry");
        let resume = cache.entry_resume(entry).expect("resume point");
        assert_eq!(resume.window_index, 0);
        assert_eq!(resume.after_time_s, Some(20.0));
        assert_eq!(resume.field_rows.as_slice(), &[8, 0, 0, 0]);
    }

    #[test]
    fn block_cache_handles_many_small_split_blocks_without_spilling() {
        let block = sample_block(1, 16, 4, 1);
        let est = CACHE_ENTRIES_OVERHEAD
            + compact_partition_upper_bound(64, 1, 16, 4, 1, 16, 0.0, 64, false, false);
        let (budget, partial) = select_cache_budget(est, est * 2);
        assert!(!partial);
        let key = CacheKey {
            planes: PlaneRange::new(0, 1),
            restrict: false,
            field_filter: None,
        };
        let mut cache = BlockCache::new(budget);
        assert!(cache.begin_recording(key));
        for _ in 0..64 {
            assert!(cache.record_block(&block));
        }
        cache.finish_recording();
        assert_eq!(cache.stats().spills, 0);
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().cached_blocks, 64);
        assert!(cache.used_bytes() <= budget);
        assert!(cache.find(key).is_some());
    }

    #[test]
    fn compact_weights_round_trip_all_encodings_bitwise() {
        let make_with = |rows: usize,
                         ch: usize,
                         corr: usize,
                         weight_fn: &dyn Fn(usize, usize, usize) -> f32| {
            let shape = BlockShape {
                rows,
                spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(ch),
                correlations: corr,
                domains: 1,
            };
            let mut block = NativeBlock::with_capacity(shape);
            let ch_idx: Vec<u32> = (0..ch as u32).collect();
            let corr_idx: Vec<u32> = (0..corr as u32).collect();
            block.reset(1, &ch_idx, &corr_idx);
            let freqs: Vec<f64> = (0..ch).map(|c| 2.0e9 + c as f64 * 1.0e5).collect();
            let proj = [DomainProjection {
                row_flag: false,
                uvw_m: [1.0, 2.0, 3.0],
                phase_shift_m: 0.0,
                pointing_offset_rad: [0.0; 2],
            }];
            for r in 0..rows {
                let vals: Vec<Complex32> = (0..ch * corr)
                    .map(|i| Complex32::new((r + i) as f32, -(i as f32)))
                    .collect();
                let mut wts = Vec::with_capacity(ch * corr);
                for c in 0..ch {
                    for p in 0..corr {
                        wts.push(weight_fn(r, c, p));
                    }
                }
                let flags: Vec<bool> = (0..ch * corr).map(|i| (r * 7 + i) % 5 == 0).collect();
                let header = NativeRowHeader {
                    selection_centres_hz: None,
                    row_flag: false,
                    context: RowContext {
                        native_frequency_ratio: 1.0,
                        original_uvw_m: None,
                        time_s: r as f64,
                        antennas: [0, 1],
                        antenna_types: [0, 0],
                        parallactic_angle_rad: [0.0; 2],
                        field: 0,
                        spectral_window: 0,
                    },
                    field_row: r as u64,
                    address: RowAddress::UNADDRESSED,
                };
                block.push_row(header, &proj, &freqs, &vals, &wts, &flags);
            }
            (block, shape)
        };
        type WeightCase = (
            &'static str,
            usize,
            usize,
            usize,
            fn(usize, usize, usize) -> f32,
        );
        let cases: [WeightCase; 6] = [
            ("uniform", 5, 17, 4, |_, _, _| -0.0_f32),
            ("per_row", 5, 17, 4, |r, _, _| 1.0 + r as f32),
            ("per_row_pol", 5, 17, 4, |r, _, p| {
                if r == 0 && p == 2 {
                    f32::from_bits(0x7fc0_0042)
                } else if p == 1 {
                    -0.0
                } else {
                    (r + 1) as f32 + p as f32 * 0.25
                }
            }),
            ("per_channel", 5, 17, 4, |r, c, _| 0.5 + (r * 31 + c) as f32),
            ("rle", 4, 32, 4, |r, c, p| {
                ((r * 4 + c / 8) as f32) + if c == 31 && p == 3 { 99.0 } else { 0.0 }
            }),
            ("full", 4, 7, 3, |r, c, p| {
                0.25 + (r * 21 + c * 3 + p) as f32
            }),
        ];
        for (name, rows, ch, corr, f) in cases {
            let (block, shape) = make_with(rows, ch, corr, &f);
            let compact = CompactBlock::from_block(&block);
            assert_eq!(
                compact.heap_bytes(),
                CompactBlock::estimate_bytes(&block),
                "{name}"
            );
            match name {
                "uniform" => assert!(matches!(compact.weights, CompactWeights::Uniform(_))),
                "per_row" => assert!(matches!(compact.weights, CompactWeights::PerRow(_))),
                "per_row_pol" => {
                    assert!(matches!(compact.weights, CompactWeights::PerRowPol(_)));
                    assert!(
                        compact.heap_bytes() as u64
                            <= compact_partition_upper_bound(
                                rows, 1, ch, corr, 1, rows, 0.0, 0, false, true
                            )
                    );
                }
                "per_channel" => assert!(matches!(compact.weights, CompactWeights::PerChannel(_))),
                "rle" => assert!(matches!(compact.weights, CompactWeights::Rle { .. })),
                "full" => assert!(matches!(compact.weights, CompactWeights::Full(_))),
                _ => unreachable!(),
            }
            let mut replayed = NativeBlock::with_capacity(shape);
            compact.replay_into(&mut replayed);
            assert_block_bitwise_equal(&block, &replayed);
        }
    }

    #[test]
    fn unpack_bits_range_handles_unaligned_starts() {
        let total = 257usize;
        let flags: Vec<bool> = (0..total).map(|i| (i * 11 + i / 5) % 4 == 1).collect();
        let mut words = vec![0u64; total.div_ceil(64)];
        pack_bits(&flags, &mut words, 0);
        for start in [0usize, 1, 7, 13, 63, 64, 65, 127, 131] {
            for len in [0usize, 1, 7, 8, 9, 63, 64, 65, 90] {
                if start + len > total {
                    continue;
                }
                let mut dst = vec![false; len];
                unpack_bits_range_onto_zeroed(&words, start, &mut dst);
                assert_eq!(
                    dst.as_slice(),
                    &flags[start..start + len],
                    "start={start} len={len}"
                );
            }
        }
    }
}
