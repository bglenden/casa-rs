// SPDX-License-Identifier: LGPL-3.0-or-later
//! Immutable compact visibility blocks ([`CompactBlockPayload`]) shared via
//! [`std::sync::Arc`] between [`super::NativeBlock`] and single-run block
//! caches, plus LSB-first 1-bit flag packing helpers shared with
//! [`super::NativeBlock`].

use casa_imaging_operator::{NativeRow, RowFlags, RowWeights};
use num_complex::Complex32;

use super::block::{DomainProjection, NativeBlock, NativeRowHeader};

/// Pack `flags` into LSB-first 1-bit `words` starting at bit `start_bit`.
///
/// Bits `[start_bit..start_bit + flags.len())` in `words` must be `0` prior to
/// this call.
#[inline]
pub fn pack_bits(flags: &[bool], words: &mut [u64], start_bit: usize) {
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

/// Clear `len` bits starting at `start_bit` in `words`.
pub(crate) fn clear_bits_range(words: &mut [u64], start_bit: usize, len: usize) {
    let mut bit = start_bit;
    let mut rem = len;
    while rem > 0 {
        let wi = bit >> 6;
        let shift = bit & 63;
        let take = (64 - shift).min(rem);
        let mask = if take == 64 {
            u64::MAX
        } else {
            ((1u64 << take) - 1) << shift
        };
        words[wi] &= !mask;
        bit += take;
        rem -= take;
    }
}

/// Set `len` bits starting at `start_bit` in `words` to `1`.
pub(crate) fn set_bits_range(words: &mut [u64], start_bit: usize, len: usize) {
    let mut bit = start_bit;
    let mut rem = len;
    while rem > 0 {
        let wi = bit >> 6;
        let shift = bit & 63;
        let take = (64 - shift).min(rem);
        let mask = if take == 64 {
            u64::MAX
        } else {
            ((1u64 << take) - 1) << shift
        };
        words[wi] |= mask;
        bit += take;
        rem -= take;
    }
}

/// Copy `len` bits starting at `start_bit` from `src` into `dst` (same bit
/// range, where `dst`'s bits in that range are initially `0`).
pub(crate) fn copy_bits_range(src: &[u64], dst: &mut [u64], start_bit: usize, len: usize) {
    let mut bit = start_bit;
    let mut rem = len;
    while rem > 0 {
        let wi = bit >> 6;
        let shift = bit & 63;
        let take = (64 - shift).min(rem);
        let mask = if take == 64 {
            u64::MAX
        } else {
            ((1u64 << take) - 1) << shift
        };
        dst[wi] |= src[wi] & mask;
        bit += take;
        rem -= take;
    }
}

/// Classification of a block's weight layout for exact compact storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WeightPlan {
    /// Every cell shares one `f32` bit pattern.
    Uniform(u32),
    /// Every channel and correlation within each row shares one weight.
    PerRow,
    /// Weights vary by `(row, correlation)` and are constant across channels.
    PerRowPol,
    /// Weights vary by `(row, channel)` and are constant across correlations.
    PerChannel,
    /// Full `[row][channel][correlation]` weights.
    Full,
}

impl WeightPlan {
    /// Heap bytes required to store weights under this plan.
    #[must_use]
    pub const fn heap_bytes(self, rows: usize, channels: usize, correlations: usize) -> usize {
        match self {
            Self::Uniform(_) => 0,
            Self::PerRow => rows * size_of::<f32>(),
            Self::PerRowPol => rows * correlations * size_of::<f32>(),
            Self::PerChannel => rows * channels * size_of::<f32>(),
            Self::Full => rows * channels * correlations * size_of::<f32>(),
        }
    }
}

/// Bitwise-exact compact weight storage for a [`CompactBlockPayload`],
/// supporting O(1) zero-copy [`RowWeights`] slicing per row.
#[derive(Clone, Debug)]
pub enum CompactWeights {
    /// Every cell in the block holds the same `f32` value (0 heap bytes).
    Uniform(f32),
    /// One `f32` weight per row (`len == rows`).
    PerRow(Box<[f32]>),
    /// One `f32` weight per `(row, correlation)` (`len == rows * correlations`).
    PerRowPol(Box<[f32]>),
    /// One `f32` weight per `(row, channel)` (`len == rows * channels`).
    PerChannel(Box<[f32]>),
    /// Full `[row][channel][correlation]` weights.
    Full(Box<[f32]>),
}

impl CompactWeights {
    /// Classify a [`NativeBlock`]'s weights into the smallest bitwise-exact
    /// [`WeightPlan`].
    #[must_use]
    pub fn classify_block(block: &NativeBlock) -> WeightPlan {
        let rows = block.len();
        let channels = block.channels();
        let correlations = block.correlations();
        if rows * channels * correlations == 0 {
            return WeightPlan::Uniform(0);
        }
        let first_bits = block.row(0, 0).weights.get(correlations, 0, 0).to_bits();
        let (mut uniform, mut per_row, mut per_row_pol, mut per_channel) = (true, true, true, true);
        for row_idx in 0..rows {
            let rw = block.row(0, row_idx).weights;
            match rw {
                RowWeights::Uniform(w) => {
                    let bits = w.to_bits();
                    uniform &= bits == first_bits;
                }
                RowWeights::PerPol(pols) => {
                    let row_first = pols[0].to_bits();
                    uniform &= row_first == first_bits;
                    for &w in pols {
                        let bits = w.to_bits();
                        uniform &= bits == first_bits;
                        per_row &= bits == row_first;
                        per_channel &= bits == row_first;
                    }
                }
                RowWeights::PerChannel(chs) => {
                    let row_first = chs[0].to_bits();
                    uniform &= row_first == first_bits;
                    for &w in chs {
                        let bits = w.to_bits();
                        uniform &= bits == first_bits;
                        per_row &= bits == row_first;
                        per_row_pol &= bits == row_first;
                    }
                }
                RowWeights::Full(full) => {
                    let row_first = full[0].to_bits();
                    uniform &= row_first == first_bits;
                    for ch in 0..channels {
                        let base = ch * correlations;
                        let ch_first = full[base].to_bits();
                        per_row &= ch_first == row_first;
                        for pol in 0..correlations {
                            let bits = full[base + pol].to_bits();
                            uniform &= bits == first_bits;
                            per_row &= bits == row_first;
                            per_row_pol &= bits == full[pol].to_bits();
                            per_channel &= bits == ch_first;
                        }
                    }
                }
            }
            if !uniform && !per_row && !per_row_pol && !per_channel {
                break;
            }
        }
        if uniform {
            WeightPlan::Uniform(first_bits)
        } else if per_row {
            WeightPlan::PerRow
        } else if per_row_pol {
            WeightPlan::PerRowPol
        } else if per_channel {
            WeightPlan::PerChannel
        } else {
            WeightPlan::Full
        }
    }

    /// Compress an owned `[row][correlation]` weight vector in place without
    /// a double-allocation spike.
    #[must_use]
    pub fn from_per_pol_vec(mut weights: Vec<f32>, rows: usize, correlations: usize) -> Self {
        if weights.is_empty() || rows == 0 || correlations == 0 {
            return Self::Uniform(0.0);
        }
        let first_bits = weights[0].to_bits();
        let (mut uniform, mut per_row) = (true, true);
        for chunk in weights.chunks_exact(correlations) {
            let row_first = chunk[0].to_bits();
            uniform &= row_first == first_bits;
            for &w in chunk {
                let bits = w.to_bits();
                uniform &= bits == first_bits;
                per_row &= bits == row_first;
            }
            if !uniform && !per_row {
                break;
            }
        }
        if uniform {
            Self::Uniform(f32::from_bits(first_bits))
        } else if per_row {
            for r in 0..rows {
                weights[r] = weights[r * correlations];
            }
            weights.truncate(rows);
            Self::PerRow(weights.into_boxed_slice())
        } else {
            Self::PerRowPol(weights.into_boxed_slice())
        }
    }

    /// Compress an owned `[row][channel][correlation]` weight vector in place
    /// without a double-allocation spike.
    #[must_use]
    pub fn from_full_vec(
        mut weights: Vec<f32>,
        rows: usize,
        channels: usize,
        correlations: usize,
    ) -> Self {
        let cells = channels * correlations;
        if weights.is_empty() || rows == 0 || cells == 0 {
            return Self::Uniform(0.0);
        }
        let first_bits = weights[0].to_bits();
        let (mut uniform, mut per_row, mut per_row_pol, mut per_channel) = (true, true, true, true);
        for row_slice in weights.chunks_exact(cells) {
            let row_first = row_slice[0].to_bits();
            uniform &= row_first == first_bits;
            for ch in 0..channels {
                let base = ch * correlations;
                let ch_first = row_slice[base].to_bits();
                per_row &= ch_first == row_first;
                for pol in 0..correlations {
                    let bits = row_slice[base + pol].to_bits();
                    uniform &= bits == first_bits;
                    per_row &= bits == row_first;
                    per_row_pol &= bits == row_slice[pol].to_bits();
                    per_channel &= bits == ch_first;
                }
            }
            if !uniform && !per_row && !per_row_pol && !per_channel {
                break;
            }
        }
        if uniform {
            Self::Uniform(f32::from_bits(first_bits))
        } else if per_row {
            for r in 0..rows {
                weights[r] = weights[r * cells];
            }
            weights.truncate(rows);
            Self::PerRow(weights.into_boxed_slice())
        } else if per_row_pol {
            for r in 0..rows {
                let src = r * cells;
                let dst = r * correlations;
                weights.copy_within(src..src + correlations, dst);
            }
            weights.truncate(rows * correlations);
            Self::PerRowPol(weights.into_boxed_slice())
        } else if per_channel {
            for r in 0..rows {
                let src_row = r * cells;
                let dst_row = r * channels;
                for ch in 0..channels {
                    weights[dst_row + ch] = weights[src_row + ch * correlations];
                }
            }
            weights.truncate(rows * channels);
            Self::PerChannel(weights.into_boxed_slice())
        } else {
            Self::Full(weights.into_boxed_slice())
        }
    }

    /// Build [`CompactWeights`] from `block` under pre-classified `plan`.
    #[must_use]
    pub fn from_block(block: &NativeBlock, plan: WeightPlan) -> Self {
        let rows = block.len();
        let channels = block.channels();
        let correlations = block.correlations();
        let cells = channels * correlations;
        match plan {
            WeightPlan::Uniform(bits) => Self::Uniform(f32::from_bits(bits)),
            WeightPlan::PerRow => {
                let mut out = Vec::with_capacity(rows);
                for row_idx in 0..rows {
                    out.push(block.row(0, row_idx).weights.get(correlations, 0, 0));
                }
                Self::PerRow(out.into_boxed_slice())
            }
            WeightPlan::PerRowPol => {
                let mut out = Vec::with_capacity(rows * correlations);
                for row_idx in 0..rows {
                    let rw = block.row(0, row_idx).weights;
                    for pol in 0..correlations {
                        out.push(rw.get(correlations, 0, pol));
                    }
                }
                Self::PerRowPol(out.into_boxed_slice())
            }
            WeightPlan::PerChannel => {
                let mut out = Vec::with_capacity(rows * channels);
                for row_idx in 0..rows {
                    let rw = block.row(0, row_idx).weights;
                    for ch in 0..channels {
                        out.push(rw.get(correlations, ch, 0));
                    }
                }
                Self::PerChannel(out.into_boxed_slice())
            }
            WeightPlan::Full => {
                let mut out = Vec::with_capacity(rows * cells);
                for row_idx in 0..rows {
                    let rw = block.row(0, row_idx).weights;
                    match rw {
                        RowWeights::Full(s) => out.extend_from_slice(s),
                        _ => {
                            for ch in 0..channels {
                                for pol in 0..correlations {
                                    out.push(rw.get(correlations, ch, pol));
                                }
                            }
                        }
                    }
                }
                Self::Full(out.into_boxed_slice())
            }
        }
    }

    /// Heap bytes owned by this weight storage.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        match self {
            Self::Uniform(_) => 0,
            Self::PerRow(w) | Self::PerRowPol(w) | Self::PerChannel(w) | Self::Full(w) => {
                w.len() * size_of::<f32>()
            }
        }
    }

    /// Zero-copy [`RowWeights`] view for `row_idx`.
    #[inline]
    #[must_use]
    pub fn row(&self, row_idx: usize, channels: usize, correlations: usize) -> RowWeights<'_> {
        match self {
            Self::Uniform(w) => RowWeights::Uniform(*w),
            Self::PerRow(rows) => RowWeights::Uniform(rows[row_idx]),
            Self::PerRowPol(row_pol) => {
                let base = row_idx * correlations;
                RowWeights::PerPol(&row_pol[base..base + correlations])
            }
            Self::PerChannel(per_ch) => {
                let base = row_idx * channels;
                RowWeights::PerChannel(&per_ch[base..base + channels])
            }
            Self::Full(full) => {
                let cells = channels * correlations;
                let base = row_idx * cells;
                RowWeights::Full(&full[base..base + cells])
            }
        }
    }
}

/// Compute the baseline locality permutation of `rows` once (`order` is empty
/// for blocks of at most 1 row).
pub(crate) fn compute_baseline_order(rows: &[NativeRowHeader]) -> Box<[u32]> {
    if rows.len() <= 1 {
        return Box::default();
    }
    let mut order: Vec<u32> = (0..rows.len() as u32).collect();
    order.sort_unstable_by_key(|&index| (rows[index as usize].context.antennas, index));
    order.into_boxed_slice()
}

/// Immutable, exact-sized compact visibility block shared via [`std::sync::Arc`]
/// between [`NativeBlock`] (on cache hit and pass-1 recording) and single-run
/// visibility caches.
#[derive(Clone, Debug)]
pub struct CompactBlockPayload {
    partition: u32,
    domains: usize,
    channel_indices: Box<[u32]>,
    correlation_indices: Box<[u32]>,
    rows: Box<[NativeRowHeader]>,
    /// Precomputed baseline-locality row permutation (empty when `rows.len() <= 1`).
    order: Box<[u32]>,
    projections: Box<[DomainProjection]>,
    /// Deduplicated frequency spectra (`runs × channels`).
    freq_spectra: Box<[f64]>,
    /// Starting index into `freq_spectra` for each row (`len == rows.len()`).
    freq_row_offsets: Box<[u32]>,
    values: Box<[Complex32]>,
    weights: CompactWeights,
    flags_bits: Box<[u64]>,
    prediction_flags_bits: Option<Box<[u64]>>,
}

impl CompactBlockPayload {
    /// Heap bytes of the `ArcInner<CompactBlockPayload>` control block plus
    /// inline struct fields when wrapped in [`std::sync::Arc`].
    #[must_use]
    pub const fn arc_overhead() -> usize {
        size_of::<Self>() + 2 * size_of::<usize>()
    }

    /// Count distinct consecutive frequency spectra in `block`.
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

    /// Exact heap bytes of all boxed slices inside this payload.
    #[must_use]
    pub fn heap_bytes(&self) -> usize {
        self.channel_indices.len() * size_of::<u32>()
            + self.correlation_indices.len() * size_of::<u32>()
            + self.rows.len() * size_of::<NativeRowHeader>()
            + self.order.len() * size_of::<u32>()
            + self.projections.len() * size_of::<DomainProjection>()
            + self.freq_spectra.len() * size_of::<f64>()
            + self.freq_row_offsets.len() * size_of::<u32>()
            + self.values.len() * size_of::<Complex32>()
            + self.weights.heap_bytes()
            + self.flags_bits.len() * size_of::<u64>()
            + self
                .prediction_flags_bits
                .as_ref()
                .map_or(0, |b| b.len() * size_of::<u64>())
    }

    /// Exact total heap bytes held by an [`std::sync::Arc<CompactBlockPayload>`].
    #[must_use]
    pub fn total_bytes(&self) -> usize {
        Self::arc_overhead() + self.heap_bytes()
    }

    /// Conservative pre-pack upper bound on [`Self::total_bytes`] for a block
    /// of the given dimensions, distinct frequency runs, and weight layout.
    #[must_use]
    pub const fn upper_bound_total_bytes(
        rows: usize,
        domains: usize,
        channels: usize,
        correlations: usize,
        max_freq_runs: usize,
        per_pol_weights: bool,
        has_prediction_flags: bool,
    ) -> usize {
        let cells = channels * correlations;
        let total_cells = rows * cells;
        let order_len = if rows > 1 { rows } else { 0 };
        let flag_words = total_cells.div_ceil(64);
        let pred_flag_words = if has_prediction_flags { flag_words } else { 0 };
        let weight_bytes = if per_pol_weights {
            rows * correlations * size_of::<f32>()
        } else {
            total_cells * size_of::<f32>()
        };
        let runs = if max_freq_runs < rows {
            max_freq_runs
        } else {
            rows
        };
        Self::arc_overhead()
            + (channels + correlations + order_len + rows) * size_of::<u32>()
            + rows * size_of::<NativeRowHeader>()
            + rows * domains * size_of::<DomainProjection>()
            + runs * channels * size_of::<f64>()
            + total_cells * size_of::<Complex32>()
            + weight_bytes
            + (flag_words + pred_flag_words) * size_of::<u64>()
    }

    /// Predict the exact [`Self::total_bytes`] and [`WeightPlan`] for `block`.
    #[must_use]
    pub fn estimate_bytes_with_plan(block: &NativeBlock) -> (usize, WeightPlan) {
        let rows = block.len();
        let domains = block.domains();
        let channels = block.channels();
        let correlations = block.correlations();
        let total_cells = rows * channels * correlations;
        let runs = Self::count_freq_runs(block);
        let plan = CompactWeights::classify_block(block);
        let weight_bytes = plan.heap_bytes(rows, channels, correlations);
        let order_len = usize::from(rows > 1) * rows;
        let flag_words = total_cells.div_ceil(64);
        let pred_flag_words = if block.has_separate_prediction_flags() {
            flag_words
        } else {
            0
        };
        let heap = (channels + correlations + order_len + rows) * size_of::<u32>()
            + rows * size_of::<NativeRowHeader>()
            + rows * domains * size_of::<DomainProjection>()
            + runs * channels * size_of::<f64>()
            + total_cells * size_of::<Complex32>()
            + weight_bytes
            + (flag_words + pred_flag_words) * size_of::<u64>();
        (Self::arc_overhead() + heap, plan)
    }

    /// Predict the exact [`Self::total_bytes`] for `block`.
    #[must_use]
    pub fn estimate_bytes(block: &NativeBlock) -> usize {
        Self::estimate_bytes_with_plan(block).0
    }

    /// Build a [`CompactBlockPayload`] directly from pre-packed owned parts
    /// with zero extra copying of `values`, `rows`, `projections`, `flags_bits`,
    /// or `freq_spectra`. Computes baseline locality order once.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn from_parts(
        partition: u32,
        domains: usize,
        channel_indices: Box<[u32]>,
        correlation_indices: Box<[u32]>,
        rows: Box<[NativeRowHeader]>,
        projections: Box<[DomainProjection]>,
        freq_spectra: Box<[f64]>,
        freq_row_offsets: Box<[u32]>,
        values: Box<[Complex32]>,
        weights: CompactWeights,
        flags_bits: Box<[u64]>,
        prediction_flags_bits: Option<Box<[u64]>>,
    ) -> Self {
        let order = compute_baseline_order(&rows);
        Self {
            partition,
            domains,
            channel_indices,
            correlation_indices,
            rows,
            order,
            projections,
            freq_spectra,
            freq_row_offsets,
            values,
            weights,
            flags_bits,
            prediction_flags_bits,
        }
    }

    /// Compress `block` into an immutable [`CompactBlockPayload`].
    #[must_use]
    pub fn from_block(block: &NativeBlock) -> Self {
        let plan = CompactWeights::classify_block(block);
        Self::from_block_with_plan(block, plan)
    }

    /// Compress `block` into an immutable [`CompactBlockPayload`] using a
    /// pre-classified [`WeightPlan`].
    #[must_use]
    pub fn from_block_with_plan(block: &NativeBlock, weight_plan: WeightPlan) -> Self {
        let rows_len = block.len();
        let domains = block.domains();
        let channels = block.channels();
        let correlations = block.correlations();
        let cells_per_row = channels * correlations;
        let total_cells = rows_len * cells_per_row;
        let runs = Self::count_freq_runs(block);
        let has_pred_flags = block.has_separate_prediction_flags();
        let mut rows = Vec::with_capacity(rows_len);
        let mut projections = Vec::with_capacity(rows_len * domains);
        let mut freq_spectra = Vec::with_capacity(runs * channels);
        let mut freq_row_offsets = Vec::with_capacity(rows_len);
        let mut values = Vec::with_capacity(total_cells);
        let mut flags_bits = vec![0u64; total_cells.div_ceil(64)];
        let mut pred_flags_bits = has_pred_flags.then(|| vec![0u64; total_cells.div_ceil(64)]);
        let mut prev_freqs: Option<&[f64]> = None;
        let mut current_offset = 0u32;
        for row_idx in 0..rows_len {
            let header = *block.header(row_idx);
            let row0 = block.row(0, row_idx);
            if prev_freqs != Some(row0.frequencies_hz) {
                current_offset = u32::try_from(freq_spectra.len())
                    .expect("deduplicated frequency spectra fit u32 offsets");
                freq_spectra.extend_from_slice(row0.frequencies_hz);
                prev_freqs = Some(row0.frequencies_hz);
            }
            freq_row_offsets.push(current_offset);
            for domain in 0..domains {
                projections.push(block.projection(domain, row_idx));
            }
            rows.push(header);
            values.extend_from_slice(row0.values);
            let bit_base = row_idx * cells_per_row;
            copy_row_flags(row0.flags, &mut flags_bits, bit_base);
            if let Some(dst_pred) = pred_flags_bits.as_mut() {
                let pred = block.prediction_row(0, row_idx).flags;
                copy_row_flags(pred, dst_pred, bit_base);
            }
        }
        Self::from_parts(
            block.partition(),
            domains,
            block.channel_indices().to_vec().into_boxed_slice(),
            block.correlation_indices().to_vec().into_boxed_slice(),
            rows.into_boxed_slice(),
            projections.into_boxed_slice(),
            freq_spectra.into_boxed_slice(),
            freq_row_offsets.into_boxed_slice(),
            values.into_boxed_slice(),
            CompactWeights::from_block(block, weight_plan),
            flags_bits.into_boxed_slice(),
            pred_flags_bits.map(Vec::into_boxed_slice),
        )
    }

    /// Number of rows.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether the block holds no rows.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Image domains each row is projected on.
    #[inline]
    #[must_use]
    pub const fn domains(&self) -> usize {
        self.domains
    }

    /// Selected channels per row.
    #[inline]
    #[must_use]
    pub fn channels(&self) -> usize {
        self.channel_indices.len()
    }

    /// Selected correlations per row.
    #[inline]
    #[must_use]
    pub fn correlations(&self) -> usize {
        self.correlation_indices.len()
    }

    /// Native channel indices.
    #[inline]
    #[must_use]
    pub fn channel_indices(&self) -> &[u32] {
        &self.channel_indices
    }

    /// Correlation indices.
    #[inline]
    #[must_use]
    pub fn correlation_indices(&self) -> &[u32] {
        &self.correlation_indices
    }

    /// Row header of `index`.
    #[inline]
    #[must_use]
    pub fn header(&self, index: usize) -> &NativeRowHeader {
        &self.rows[index]
    }

    /// Domain projection of `(domain, index)`.
    #[inline]
    #[must_use]
    pub(crate) fn projection(&self, domain: usize, index: usize) -> DomainProjection {
        self.projections[index * self.domains + domain]
    }

    /// Selected partition ordinal.
    #[inline]
    #[must_use]
    pub const fn partition(&self) -> u32 {
        self.partition
    }

    /// Deduplicated frequency spectra (`runs × channels`).
    #[inline]
    #[must_use]
    pub fn freq_spectra(&self) -> &[f64] {
        &self.freq_spectra
    }

    /// Per-row starting offsets into [`Self::freq_spectra`].
    #[inline]
    #[must_use]
    pub fn freq_row_offsets(&self) -> &[u32] {
        &self.freq_row_offsets
    }

    /// Compact weight storage.
    #[inline]
    #[must_use]
    pub fn weights(&self) -> &CompactWeights {
        &self.weights
    }

    /// Whether separate prediction flags are present.
    #[inline]
    #[must_use]
    pub const fn has_separate_prediction_flags(&self) -> bool {
        self.prediction_flags_bits.is_some()
    }

    /// Row index at `position` of the precomputed baseline-locality order.
    #[inline]
    #[must_use]
    pub fn ordered_row(&self, position: usize) -> usize {
        self.order
            .get(position)
            .map_or(position, |&index| index as usize)
    }

    /// Row `index` as the operator of image domain `domain` reads it.
    #[inline]
    #[must_use]
    pub fn row(&self, domain: usize, index: usize) -> NativeRow<'_> {
        assert!(
            domain < self.domains,
            "the block projects on {} domains",
            self.domains
        );
        let header = &self.rows[index];
        let projection = &self.projections[index * self.domains + domain];
        let channels = self.channels();
        let correlations = self.correlations();
        let cells = channels * correlations;
        let freq_off = self.freq_row_offsets[index] as usize;
        NativeRow {
            selection_centres_hz: header.selection_centres_hz,
            uvw_m: projection.uvw_m,
            phase_shift_m: projection.phase_shift_m,
            pointing_offset_rad: projection.pointing_offset_rad,
            frequencies_hz: &self.freq_spectra[freq_off..freq_off + channels],
            values: &self.values[index * cells..(index + 1) * cells],
            weights: self.weights.row(index, channels, correlations),
            flags: RowFlags::Packed {
                words: &self.flags_bits,
                bit_offset: index * cells,
                len: cells,
            },
            row_flag: header.row_flag || projection.row_flag,
            context: header.context,
        }
    }

    /// Row `index` as the final model predictor reads it.
    #[inline]
    #[must_use]
    pub fn prediction_row(&self, domain: usize, index: usize) -> NativeRow<'_> {
        let mut row = self.row(domain, index);
        if let Some(pred_bits) = self.prediction_flags_bits.as_deref() {
            let cells = self.channels() * self.correlations();
            row.flags = RowFlags::Packed {
                words: pred_bits,
                bit_offset: index * cells,
                len: cells,
            };
        }
        row
    }
}

fn copy_row_flags(flags: RowFlags<'_>, dst: &mut [u64], dst_bit_offset: usize) {
    match flags {
        RowFlags::Bool(slice) => pack_bits(slice, dst, dst_bit_offset),
        RowFlags::Packed {
            words,
            bit_offset,
            len,
        } => {
            if bit_offset == dst_bit_offset {
                copy_bits_range(words, dst, bit_offset, len);
            } else {
                for i in 0..len {
                    let sbit = bit_offset + i;
                    if (words[sbit >> 6] & (1u64 << (sbit & 63))) != 0 {
                        let dbit = dst_bit_offset + i;
                        dst[dbit >> 6] |= 1u64 << (dbit & 63);
                    }
                }
            }
        }
    }
}
