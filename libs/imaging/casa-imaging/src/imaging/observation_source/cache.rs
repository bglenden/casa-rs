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

    fn fill_into(
        &self,
        channels: usize,
        correlations: usize,
        total_cells: usize,
        out: &mut Vec<f32>,
    ) {
        if total_cells == 0 {
            return;
        }
        let cells_per_row = channels * correlations;
        match self {
            Self::Uniform(bits) => {
                out.resize(out.len() + total_cells, f32::from_bits(*bits));
            }
            Self::PerRow(rows) => {
                for &bits in rows {
                    out.resize(out.len() + cells_per_row, f32::from_bits(bits));
                }
            }
            Self::PerRowPol(row_pol) => {
                for src in row_pol.chunks_exact(correlations) {
                    let row_start = out.len();
                    match correlations {
                        1 => out.resize(row_start + channels, f32::from_bits(src[0])),
                        2 => {
                            out.extend_from_slice(&[
                                f32::from_bits(src[0]),
                                f32::from_bits(src[1]),
                            ]);
                            fill_pattern_doubling(out, row_start, 2, cells_per_row);
                        }
                        4 => {
                            out.extend_from_slice(&[
                                f32::from_bits(src[0]),
                                f32::from_bits(src[1]),
                                f32::from_bits(src[2]),
                                f32::from_bits(src[3]),
                            ]);
                            fill_pattern_doubling(out, row_start, 4, cells_per_row);
                        }
                        _ => {
                            out.extend(src.iter().copied().map(f32::from_bits));
                            fill_pattern_doubling(out, row_start, correlations, cells_per_row);
                        }
                    }
                }
            }
            Self::PerChannel(per_ch) => match correlations {
                1 => out.extend(per_ch.iter().copied().map(f32::from_bits)),
                2 => {
                    for &bits in per_ch {
                        let v = f32::from_bits(bits);
                        out.extend_from_slice(&[v, v]);
                    }
                }
                4 => {
                    for &bits in per_ch {
                        let v = f32::from_bits(bits);
                        out.extend_from_slice(&[v, v, v, v]);
                    }
                }
                _ => {
                    for &bits in per_ch {
                        out.resize(out.len() + correlations, f32::from_bits(bits));
                    }
                }
            },
            Self::Rle { values, lens } => {
                for (&bits, &len) in values.iter().zip(lens.iter()) {
                    out.resize(out.len() + len as usize, f32::from_bits(bits));
                }
            }
            Self::Full(weights) => out.extend_from_slice(weights),
        }
    }
}

fn fill_pattern_doubling(out: &mut Vec<f32>, row_start: usize, mut filled: usize, target: usize) {
    while filled < target {
        let take = filled.min(target - filled);
        out.extend_from_within(row_start..row_start + take);
        filled += take;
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

    /// Zero-copy view of the block's 1-bit LSB-first packed flags.
    ///
    /// Bit `row * (channels * correlations) + ch * correlations + pol` is `1`
    /// when flagged. Intended both for [`Self::replay_into`] and for a direct
    /// `CompactBlock -> Metal ring fill` bypass (Wave 2B) that reads
    /// `values`, `weights`, `freq_spectra`/`freq_run_lens`, and `packed_flags`
    /// without inflating flags 8× into `Vec<bool>` or expanding frequencies
    /// per row.
    #[inline]
    pub(super) fn packed_flags(&self) -> PackedFlags<'_> {
        PackedFlags(self.flags_bits.as_ref())
    }

    /// Inflate this compact block back into a reusable [`NativeBlock`] buffer.
    ///
    /// Callers that only need placement + Metal ring upload can avoid the 8×
    /// `bool` flag expansion and per-row `freq_spectra` expansion by reading
    /// [`Self::packed_flags`], `freq_spectra`/`freq_run_lens`, and
    /// `CompactWeights` directly.
    pub(super) fn replay_into(&self, out: &mut NativeBlock) {
        out.reset(
            self.domains,
            &self.channel_indices,
            &self.correlation_indices,
        );
        out.set_partition(self.partition);
        let channels = self.channel_indices.len();
        let correlations = self.correlation_indices.len();
        let total_cells = self.rows.len() * channels * correlations;
        let flags_view = self.packed_flags();
        out.extend_rows_bulk_with(
            &self.rows,
            &self.projections,
            (&self.freq_spectra, &self.freq_run_lens),
            &self.values,
            |weights| {
                self.weights
                    .fill_into(channels, correlations, total_cells, weights);
            },
            |flags| flags_view.unpack_into_zeroed(flags),
        );
    }
}

/// Read-only view over [`CompactBlock`]'s LSB-first 1-bit packed flags.
///
/// Layout: `word = bit >> 6`, `mask = 1u64 << (bit & 63)` where
/// `bit = row * (channels * correlations) + ch * correlations + pol`.
/// Exposed as the contract for a direct `CompactBlock -> Metal ring fill`
/// bypass (Wave 2B) without unpacking into `Vec<bool>`.
#[derive(Clone, Copy, Debug)]
pub(super) struct PackedFlags<'a>(&'a [u64]);

impl<'a> PackedFlags<'a> {
    /// Unpack `out.len()` flag bits starting at bit 0 into zero-initialized `out`.
    pub(super) fn unpack_into_zeroed(self, out: &mut [bool]) {
        unpack_bits_onto_zeroed(self.0, out);
    }

    /// Return whether cell `bit` is flagged.
    #[cfg(test)]
    #[inline]
    pub(super) fn is_flagged(self, bit: usize) -> bool {
        (self.0[bit >> 6] & (1u64 << (bit & 63))) != 0
    }

    /// Return whether any correlation of `channel` in a row starting at
    /// `row_cell_base = row * channels * correlations` is flagged.
    #[cfg(test)]
    #[inline]
    pub(super) fn channel_any_flagged(
        self,
        row_cell_base: usize,
        channel: usize,
        correlations: usize,
    ) -> bool {
        let start = row_cell_base + channel * correlations;
        let word = self.0[start >> 6];
        let shift = start & 63;
        if shift + correlations <= 64 {
            let mask = if correlations == 64 {
                u64::MAX
            } else {
                (1u64 << correlations) - 1
            };
            (word & (mask << shift)) != 0
        } else {
            (start..start + correlations).any(|bit| self.is_flagged(bit))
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
#[path = "cache_tests.rs"]
mod tests;
