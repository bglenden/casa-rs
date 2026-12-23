// SPDX-License-Identifier: LGPL-3.0-or-later
//! Owned and zero-copy shared native rows of one bounded source block.

use std::sync::Arc;

use casa_imaging_operator::{NativeRow, RowContext, RowFlags, RowSpectrum, RowWeights};
use num_complex::Complex32;

use super::compact::{
    CompactBlockPayload, clear_bits_range, copy_bits_range, pack_bits, set_bits_range,
};

/// Where a row lives in its MeasurementSet, for the model-column writer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowAddress {
    /// Physical MAIN row.
    pub physical_row: u64,
    /// MAIN `DATA_DESC_ID`.
    pub data_description: i32,
}

impl RowAddress {
    /// The address of a row no MeasurementSet row holds: what a source
    /// that writes nothing back gives (the observation-batch route until
    /// it writes through an update session, step 5 of #932).
    pub const UNADDRESSED: Self = Self {
        physical_row: u64::MAX,
        data_description: -1,
    };
}

/// A row's baseline in the frame of one image domain: CASA rotates each
/// mapper's uvw to its own phase centre (`FTMachine::rotateUVW`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DomainProjection {
    /// Exclude this row from this domain, independently of other domains.
    /// Combined with the shared row flag; does not alter persisted flags.
    pub row_flag: bool,
    /// Baseline `[u, v, w]` in metres in the domain's phase-centre frame.
    pub uvw_m: [f64; 3],
    /// Path-length shift to the domain's phase centre in metres.
    pub phase_shift_m: f64,
    /// Offset of the row's pointing centre from the domain's reference
    /// direction as direction cosines `[Δl, Δm]` along the image axes, in
    /// radians ([`NativeRow::pointing_offset_rad`]).
    pub pointing_offset_rad: [f64; 2],
}

/// Values of one native row shared by every image domain.
#[derive(Clone, Copy, Debug)]
pub struct NativeRowHeader {
    /// The first two selected centres retained across wave restriction.
    pub selection_centres_hz: Option<[f64; 2]>,
    /// Row flag (MAIN `FLAG_ROW`, or a row CASA excludes from imaging).
    pub row_flag: bool,
    /// Per-row context for kernel-set cell selection.
    pub context: RowContext,
    /// Zero-based index of this row within its partition and field, in source
    /// arrival order (#1085).
    pub field_row: u64,
    /// MeasurementSet address.
    pub address: RowAddress,
}

/// The largest block a source delivers ([`super::BoundedSource::maximum_block`]):
/// what each pass sizes its per-block storage by, and admits before it
/// allocates it.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BlockShape {
    /// Rows.
    pub rows: usize,
    /// Selected channels per row and their frequencies' extent, which bound
    /// the samples a row places ([`RowSpectrum`]).
    pub spectrum: RowSpectrum,
    /// Selected correlations per row.
    pub correlations: usize,
    /// Image domains each row is projected on.
    pub domains: usize,
}

/// Compact allocation layout for a [`NativeBlock`] whose source knows tighter
/// bounds on distinct frequency spectra per block, channel-constant `WEIGHT`
/// storage, and whether separate prediction flags are ever populated.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct CompactBlockLayout {
    /// Block row, channel, correlation, and domain counts.
    pub shape: BlockShape,
    /// Maximum distinct frequency spectra stored in one block (`<= shape.rows`).
    pub max_spectra: usize,
    /// Whether every row's weights are constant across channels (`WEIGHT` column).
    pub channel_constant_weights: bool,
    /// Whether a writing pass may populate separate prediction flags.
    pub separate_prediction_flags: bool,
}

impl CompactBlockLayout {
    /// Conservative layout for any source whose only known bound is `shape`:
    /// up to `shape.rows` distinct spectra, full per-channel weights, and
    /// separate prediction flags (still 1-bit packed).
    #[must_use]
    pub const fn from_shape(shape: BlockShape) -> Self {
        Self {
            shape,
            max_spectra: shape.rows,
            channel_constant_weights: false,
            separate_prediction_flags: true,
        }
    }

    /// Exact heap bytes a compact [`NativeBlock`] pre-allocated for this layout
    /// holds ([`NativeBlock::with_layout`]).
    ///
    /// ADR-0016 counting law:
    /// - 1-bit packed flags (`total_cells.div_ceil(64) * 8 B`, doubled only
    ///   when `separate_prediction_flags` is true)
    /// - Deduplicated frequency spectra (`max_spectra.min(rows) * channels * 8 B`
    ///   plus `rows * 4 B` per-row offsets)
    /// - Channel-constant `WEIGHT` storage (`rows * correlations * 4 B`) when
    ///   `channel_constant_weights`, else full `total_cells * 4 B`
    /// - On cache hit (`NativeBlock::attach_shared`), `Arc` sharing adds zero
    ///   extra bytes (the payload is owned and charged by the cache).
    #[must_use]
    pub const fn bytes(self) -> u64 {
        let rows = self.shape.rows;
        let channels = self.shape.channels();
        let corr = self.shape.correlations;
        let cells = channels * corr;
        let total_cells = rows * cells;
        let flag_words = total_cells.div_ceil(64);
        let flag_planes = if self.separate_prediction_flags { 2 } else { 1 };
        let weight_elems = if self.channel_constant_weights {
            rows * corr
        } else {
            total_cells
        };
        let spectra = if self.max_spectra < rows {
            self.max_spectra
        } else {
            rows
        };
        let per_row = size_of::<NativeRowHeader>()
            + 2 * size_of::<u32>() // order + row_freq_offset
            + self.shape.domains * size_of::<DomainProjection>();
        (rows * per_row
            + (channels + corr) * size_of::<u32>()
            + spectra * channels * size_of::<f64>()
            + total_cells * size_of::<Complex32>()
            + weight_elems * size_of::<f32>()
            + flag_planes * flag_words * size_of::<u64>()) as u64
    }
}

impl BlockShape {
    /// Selected channels per row.
    #[must_use]
    pub const fn channels(self) -> usize {
        self.spectrum.channels
    }

    /// Bytes a [`NativeBlock`] of this shape holds
    /// ([`NativeBlock::with_capacity`]).
    #[must_use]
    pub const fn bytes(self) -> u64 {
        CompactBlockLayout::from_shape(self).bytes()
    }

    /// Bytes a [`NativeBlock`] of this shape holds when its rows share one
    /// spectrum and their samples ([`NativeBlock::shared_with_capacity`]):
    /// each row's header, order entry and projections, and one row's
    /// frequencies, values, weights and 1-bit flags.
    #[must_use]
    pub const fn shared_bytes(self) -> u64 {
        let channels = self.channels();
        let cells = channels * self.correlations;
        let per_row = size_of::<NativeRowHeader>()
            + size_of::<u32>()
            + self.domains * size_of::<DomainProjection>();
        let samples = channels * size_of::<f64>()
            + cells * (size_of::<Complex32>() + size_of::<f32>())
            + cells.div_ceil(64) * size_of::<u64>();
        (self.rows * per_row + samples + (channels + self.correlations) * size_of::<u32>()) as u64
    }
}

#[derive(Clone, Debug)]
enum MutableWeights {
    /// Per-row per-correlation weights (`len == rows * correlations`).
    PerPol(Vec<f32>),
    /// Full `[row][channel][correlation]` weights.
    Full(Vec<f32>),
}

impl Default for MutableWeights {
    fn default() -> Self {
        Self::Full(Vec::new())
    }
}

impl MutableWeights {
    fn capacity_bytes(&self) -> usize {
        match self {
            Self::PerPol(w) | Self::Full(w) => w.capacity() * size_of::<f32>(),
        }
    }

    fn clear(&mut self) {
        match self {
            Self::PerPol(w) | Self::Full(w) => w.clear(),
        }
    }

    fn is_per_pol(&self) -> bool {
        matches!(self, Self::PerPol(_))
    }
}

/// Owned, reusable compact native-block storage.
#[derive(Clone, Debug, Default)]
struct MutableBlock {
    partition: u32,
    domains: usize,
    rows: Vec<NativeRowHeader>,
    /// Row indices in locality order; empty in arrival order.
    order: Vec<u32>,
    projections: Vec<DomainProjection>,
    channel_indices: Vec<u32>,
    correlation_indices: Vec<u32>,
    /// Deduplicated consecutive frequency spectra (`runs × channels`).
    freq_spectra: Vec<f64>,
    /// Starting offset into `freq_spectra` for each row (empty when `shared`).
    row_freq_offset: Vec<u32>,
    values: Vec<Complex32>,
    weights: MutableWeights,
    /// LSB-first 1-bit packed flags (`total_cells.div_ceil(64)` words).
    flags_bits: Vec<u64>,
    /// Optional separate LSB-first 1-bit packed prediction flags.
    prediction_flags_bits: Vec<u64>,
    /// Whether every row reads the first row's frequencies, values, weights
    /// and flags ([`NativeBlock::reset_shared`]).
    shared: bool,
}

impl MutableBlock {
    fn with_layout(layout: CompactBlockLayout) -> Self {
        let shape = layout.shape;
        let channels = shape.channels();
        let cells = shape.rows * channels * shape.correlations;
        let spectra = layout.max_spectra.min(shape.rows);
        let weights = if layout.channel_constant_weights {
            MutableWeights::PerPol(Vec::with_capacity(shape.rows * shape.correlations))
        } else {
            MutableWeights::Full(Vec::with_capacity(cells))
        };
        Self {
            partition: 0,
            domains: shape.domains,
            rows: Vec::with_capacity(shape.rows),
            order: Vec::with_capacity(shape.rows),
            projections: Vec::with_capacity(shape.rows * shape.domains),
            channel_indices: Vec::with_capacity(channels),
            correlation_indices: Vec::with_capacity(shape.correlations),
            freq_spectra: Vec::with_capacity(spectra * channels),
            row_freq_offset: Vec::with_capacity(shape.rows),
            values: Vec::with_capacity(cells),
            weights,
            flags_bits: Vec::with_capacity(cells.div_ceil(64)),
            prediction_flags_bits: Vec::new(),
            shared: false,
        }
    }

    fn shared_with_capacity(shape: BlockShape) -> Self {
        let channels = shape.channels();
        let cells = channels * shape.correlations;
        Self {
            partition: 0,
            domains: shape.domains,
            rows: Vec::with_capacity(shape.rows),
            order: Vec::with_capacity(shape.rows),
            projections: Vec::with_capacity(shape.rows * shape.domains),
            channel_indices: Vec::with_capacity(channels),
            correlation_indices: Vec::with_capacity(shape.correlations),
            freq_spectra: Vec::with_capacity(channels),
            row_freq_offset: Vec::new(),
            values: Vec::with_capacity(cells),
            weights: MutableWeights::Full(Vec::with_capacity(cells)),
            flags_bits: Vec::with_capacity(cells.div_ceil(64)),
            prediction_flags_bits: Vec::new(),
            shared: true,
        }
    }

    fn capacity_bytes(&self) -> u64 {
        (self.rows.capacity() * size_of::<NativeRowHeader>()
            + self.projections.capacity() * size_of::<DomainProjection>()
            + (self.order.capacity()
                + self.channel_indices.capacity()
                + self.correlation_indices.capacity()
                + self.row_freq_offset.capacity())
                * size_of::<u32>()
            + self.freq_spectra.capacity() * size_of::<f64>()
            + self.values.capacity() * size_of::<Complex32>()
            + self.weights.capacity_bytes()
            + (self.flags_bits.capacity() + self.prediction_flags_bits.capacity())
                * size_of::<u64>()) as u64
    }

    fn channels(&self) -> usize {
        self.channel_indices.len()
    }

    fn correlations(&self) -> usize {
        self.correlation_indices.len()
    }

    fn reset(
        &mut self,
        domains: usize,
        channel_indices: &[u32],
        correlation_indices: &[u32],
        per_pol_weights: bool,
    ) {
        assert!(
            domains > 0 && !channel_indices.is_empty() && !correlation_indices.is_empty(),
            "a native block projects on one domain and selects one channel and correlation"
        );
        self.partition = 0;
        self.domains = domains;
        self.shared = false;
        self.rows.clear();
        self.order.clear();
        self.projections.clear();
        self.freq_spectra.clear();
        self.row_freq_offset.clear();
        self.values.clear();
        self.weights.clear();
        if self.weights.is_per_pol() != per_pol_weights {
            let buf = match std::mem::take(&mut self.weights) {
                MutableWeights::PerPol(w) | MutableWeights::Full(w) => w,
            };
            self.weights = if per_pol_weights {
                MutableWeights::PerPol(buf)
            } else {
                MutableWeights::Full(buf)
            };
        }
        self.flags_bits.clear();
        self.prediction_flags_bits.clear();
        self.channel_indices.clear();
        self.channel_indices.extend_from_slice(channel_indices);
        self.correlation_indices.clear();
        self.correlation_indices
            .extend_from_slice(correlation_indices);
    }

    fn push_dedup_spectrum(&mut self, frequencies_hz: &[f64]) {
        let channels = self.channels();
        let reuse = self.row_freq_offset.last().copied().filter(|&off| {
            let start = off as usize;
            &self.freq_spectra[start..start + channels] == frequencies_hz
        });
        let offset = match reuse {
            Some(off) => off,
            None => {
                let off = u32::try_from(self.freq_spectra.len())
                    .expect("deduplicated frequency spectra fit u32 offsets");
                self.freq_spectra.extend_from_slice(frequencies_hz);
                off
            }
        };
        self.row_freq_offset.push(offset);
    }

    fn row(&self, domain: usize, index: usize) -> NativeRow<'_> {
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
        let samples = if self.shared { 0 } else { index };
        let freq_off = if self.shared {
            0
        } else {
            self.row_freq_offset[index] as usize
        };
        let weights = match &self.weights {
            MutableWeights::PerPol(w) => {
                RowWeights::PerPol(&w[samples * correlations..(samples + 1) * correlations])
            }
            MutableWeights::Full(w) => RowWeights::Full(&w[samples * cells..(samples + 1) * cells]),
        };
        NativeRow {
            selection_centres_hz: header.selection_centres_hz,
            uvw_m: projection.uvw_m,
            phase_shift_m: projection.phase_shift_m,
            pointing_offset_rad: projection.pointing_offset_rad,
            frequencies_hz: &self.freq_spectra[freq_off..freq_off + channels],
            values: &self.values[samples * cells..(samples + 1) * cells],
            weights,
            flags: RowFlags::Packed {
                words: &self.flags_bits,
                bit_offset: samples * cells,
                len: cells,
            },
            row_flag: header.row_flag || projection.row_flag,
            context: header.context,
        }
    }

    fn prediction_row(&self, domain: usize, index: usize) -> NativeRow<'_> {
        let mut row = self.row(domain, index);
        if !self.prediction_flags_bits.is_empty() {
            let cells = self.channels() * self.correlations();
            row.flags = RowFlags::Packed {
                words: &self.prediction_flags_bits,
                bit_offset: index * cells,
                len: cells,
            };
        }
        row
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "NativeBlock is allocated twice per stream; keeping Owned inline avoids an extra heap Box"
)]
#[derive(Clone, Debug)]
enum BlockStorage {
    Owned(MutableBlock),
    Shared {
        payload: Arc<CompactBlockPayload>,
        ordered: bool,
    },
}

impl Default for BlockStorage {
    fn default() -> Self {
        Self::Owned(MutableBlock::default())
    }
}

/// One block of native rows sharing a channel and correlation layout,
/// projected on every image domain of the pass.
///
/// Storage is either [`BlockStorage::Owned`] (reusable compact mutable vectors
/// with deduplicated frequency spectra, 1-bit packed flags, and optional
/// per-polarization weights) or [`BlockStorage::Shared`] (an O(1) zero-copy
/// `Arc<CompactBlockPayload>` reference from the single-run visibility cache).
#[derive(Clone, Debug, Default)]
pub struct NativeBlock {
    storage: BlockStorage,
    /// Pre-allocated layout remembered across `Shared -> Owned` transitions so
    /// switching back to mutable packing never triggers geometric `Vec` growth.
    layout: Option<CompactBlockLayout>,
}

impl NativeBlock {
    /// An empty block with room for every block of `shape`, so filling it
    /// never grows it beyond [`BlockShape::bytes`].
    #[must_use]
    pub fn with_capacity(shape: BlockShape) -> Self {
        Self::with_layout(CompactBlockLayout::from_shape(shape))
    }

    /// An empty block with room for every block matching `layout`, so filling
    /// it never grows it beyond [`CompactBlockLayout::bytes`].
    #[must_use]
    pub fn with_layout(layout: CompactBlockLayout) -> Self {
        Self {
            storage: BlockStorage::Owned(MutableBlock::with_layout(layout)),
            layout: Some(layout),
        }
    }

    /// An empty block with room for every block of `shape` whose rows share
    /// their spectrum and samples ([`Self::reset_shared`]), so filling it
    /// never grows it beyond [`BlockShape::shared_bytes`].
    #[must_use]
    pub fn shared_with_capacity(shape: BlockShape) -> Self {
        Self {
            storage: BlockStorage::Owned(MutableBlock::shared_with_capacity(shape)),
            layout: None,
        }
    }

    /// Attach an immutable [`CompactBlockPayload`] in O(1) without copying
    /// visibilities, flags, weights, or frequencies, releasing any owned
    /// mutable buffers. Locality ordering starts in arrival order until
    /// [`Self::order_rows_by_baseline`] is called.
    pub fn attach_shared(&mut self, payload: Arc<CompactBlockPayload>) {
        self.storage = BlockStorage::Shared {
            payload,
            ordered: false,
        };
    }

    /// Drop any owned mutable buffers while remembering this block's layout so
    /// a source building an immutable [`CompactBlockPayload`] directly never
    /// holds owned and compact allocations simultaneously.
    pub fn release_owned(&mut self) {
        self.storage = BlockStorage::Owned(MutableBlock::default());
    }

    /// Whether this block currently borrows a shared [`CompactBlockPayload`].
    #[must_use]
    pub const fn is_shared_payload(&self) -> bool {
        matches!(self.storage, BlockStorage::Shared { .. })
    }

    /// Return a mutable reference to owned storage, re-allocating from the
    /// remembered [`CompactBlockLayout`] if transitioning out of `Shared`.
    fn owned_mut(&mut self) -> &mut MutableBlock {
        if matches!(self.storage, BlockStorage::Shared { .. }) {
            let block = self
                .layout
                .map_or_else(MutableBlock::default, MutableBlock::with_layout);
            self.storage = BlockStorage::Owned(block);
        }
        match &mut self.storage {
            BlockStorage::Owned(block) => block,
            BlockStorage::Shared { .. } => unreachable!("switched to owned above"),
        }
    }

    /// Bytes the block's owned buffers hold now, from their capacities: at most
    /// [`CompactBlockLayout::bytes`] (or [`BlockShape::bytes`]) for owned
    /// blocks, and `0` when sharing an immutable [`CompactBlockPayload`] whose
    /// bytes are owned and charged by its cache.
    #[must_use]
    pub fn capacity_bytes(&self) -> u64 {
        match &self.storage {
            BlockStorage::Owned(block) => block.capacity_bytes(),
            BlockStorage::Shared { .. } => 0,
        }
    }

    /// Empty the block and set the layout of the rows that follow: the
    /// number of image domains each row is projected on, and the native
    /// channel and correlation indices every row selects.
    pub fn reset(&mut self, domains: usize, channel_indices: &[u32], correlation_indices: &[u32]) {
        self.reset_compact(domains, channel_indices, correlation_indices, false);
    }

    /// Like [`Self::reset`], choosing whether weights are stored per
    /// correlation (`per_pol_weights == true`, e.g. `WEIGHT` column) or per
    /// `(channel, correlation)` cell (`false`, `WEIGHT_SPECTRUM`).
    pub fn reset_compact(
        &mut self,
        domains: usize,
        channel_indices: &[u32],
        correlation_indices: &[u32],
        per_pol_weights: bool,
    ) {
        self.owned_mut().reset(
            domains,
            channel_indices,
            correlation_indices,
            per_pol_weights,
        );
    }

    /// Identify which selected partition filled this block (#1085).
    pub fn set_partition(&mut self, partition: u32) {
        self.owned_mut().partition = partition;
    }

    /// [`Self::reset`] for rows that all have `frequencies_hz` and, in
    /// every channel and correlation, a zero value, a unit weight and no
    /// flag: the block keeps them once, and the rows that follow come from
    /// [`Self::push_shared_row`]. Each row then reads exactly as
    /// [`Self::push_row`] would have made it with those samples.
    pub fn reset_shared(
        &mut self,
        domains: usize,
        channel_indices: &[u32],
        correlation_indices: &[u32],
        frequencies_hz: &[f64],
    ) {
        let owned = self.owned_mut();
        owned.reset(domains, channel_indices, correlation_indices, false);
        assert_eq!(
            frequencies_hz.len(),
            channel_indices.len(),
            "frequencies per row"
        );
        let cells = channel_indices.len() * correlation_indices.len();
        owned.freq_spectra.extend_from_slice(frequencies_hz);
        owned.values.resize(cells, Complex32::default());
        if let MutableWeights::Full(weights) = &mut owned.weights {
            weights.resize(cells, 1.0);
        }
        owned.flags_bits.resize(cells.div_ceil(64), 0);
        owned.shared = true;
    }

    /// Append one row of the shared spectrum and samples
    /// ([`Self::reset_shared`]): its header and its projection on every
    /// domain.
    pub fn push_shared_row(&mut self, header: NativeRowHeader, projections: &[DomainProjection]) {
        let owned = self.owned_mut();
        assert!(owned.shared, "shared rows follow reset_shared");
        assert_eq!(
            projections.len(),
            owned.domains,
            "one projection per domain"
        );
        owned.rows.push(header);
        owned.order.clear();
        owned.projections.extend_from_slice(projections);
    }

    /// Append one row: its projection on every domain, `frequencies_hz` per
    /// channel, `values`, `weights` and `flags` per channel and correlation.
    pub fn push_row(
        &mut self,
        header: NativeRowHeader,
        projections: &[DomainProjection],
        frequencies_hz: &[f64],
        values: &[Complex32],
        weights: &[f32],
        flags: &[bool],
    ) {
        let owned = self.owned_mut();
        assert!(
            !owned.shared,
            "a block of shared rows takes push_shared_row"
        );
        let channels = owned.channels();
        let correlations = owned.correlations();
        let cells = channels * correlations;
        assert_eq!(
            projections.len(),
            owned.domains,
            "one projection per domain"
        );
        assert_eq!(frequencies_hz.len(), channels, "frequencies per row");
        assert!(
            values.len() == cells && weights.len() == cells && flags.len() == cells,
            "values, weights and flags per row must be channels × correlations"
        );
        let bit_start = owned.rows.len() * cells;
        let need_words = (bit_start + cells).div_ceil(64);
        if owned.flags_bits.len() < need_words {
            owned.flags_bits.resize(need_words, 0);
        }
        pack_bits(flags, &mut owned.flags_bits, bit_start);
        owned.values.extend_from_slice(values);
        match &mut owned.weights {
            MutableWeights::Full(w) => w.extend_from_slice(weights),
            MutableWeights::PerPol(w) => {
                w.extend_from_slice(&weights[..correlations]);
            }
        }
        owned.rows.push(header);
        owned.order.clear();
        owned.projections.extend_from_slice(projections);
        owned.push_dedup_spectrum(frequencies_hz);
    }

    /// Append one row with `fill` writing the row's values, weights, and flags
    /// in place using caller-provided `flag_scratch` (resized to `cells` and
    /// zeroed, then packed into 1-bit flags).
    ///
    /// When the block was reset with `per_pol_weights == true`, `weights_out`
    /// has length `correlations`; otherwise `channels × correlations`.
    /// When `fill` fails the block is left unchanged and the error returned.
    pub fn push_row_with_scratch<E>(
        &mut self,
        header: NativeRowHeader,
        projections: &[DomainProjection],
        frequencies_hz: &[f64],
        flag_scratch: &mut Vec<bool>,
        fill: impl FnOnce(&mut [Complex32], &mut [f32], &mut [bool]) -> Result<(), E>,
    ) -> Result<(), E> {
        let owned = self.owned_mut();
        assert!(
            !owned.shared,
            "a block of shared rows takes push_shared_row"
        );
        let channels = owned.channels();
        let correlations = owned.correlations();
        let cells = channels * correlations;
        assert_eq!(
            projections.len(),
            owned.domains,
            "one projection per domain"
        );
        assert_eq!(frequencies_hz.len(), channels, "frequencies per row");
        let v_start = owned.values.len();
        owned.values.resize(v_start + cells, Complex32::default());
        let (w_start, w_slice) = match &mut owned.weights {
            MutableWeights::PerPol(w) => {
                let s = w.len();
                w.resize(s + correlations, 0.0);
                (s, &mut w[s..])
            }
            MutableWeights::Full(w) => {
                let s = w.len();
                w.resize(s + cells, 0.0);
                (s, &mut w[s..])
            }
        };
        flag_scratch.clear();
        flag_scratch.resize(cells, false);
        if let Err(error) = fill(&mut owned.values[v_start..], w_slice, flag_scratch) {
            owned.values.truncate(v_start);
            match &mut owned.weights {
                MutableWeights::PerPol(w) | MutableWeights::Full(w) => w.truncate(w_start),
            }
            return Err(error);
        }
        let bit_start = owned.rows.len() * cells;
        let need_words = (bit_start + cells).div_ceil(64);
        if owned.flags_bits.len() < need_words {
            owned.flags_bits.resize(need_words, 0);
        }
        pack_bits(flag_scratch, &mut owned.flags_bits, bit_start);
        owned.rows.push(header);
        owned.order.clear();
        owned.projections.extend_from_slice(projections);
        owned.push_dedup_spectrum(frequencies_hz);
        Ok(())
    }

    /// Give the most recently appended row separate per-channel grid and
    /// prediction selections. Each mask is true for a selected channel.
    pub fn separate_last_row_selection(&mut self, grid: &[bool], prediction: &[bool]) {
        let owned = self.owned_mut();
        let channels = owned.channels();
        let products = owned.correlations();
        assert!(!owned.shared && grid.len() == channels && prediction.len() == channels);
        let cells = channels * products;
        let row_idx = owned.rows.len() - 1;
        let bit_start = row_idx * cells;
        let need_words = (bit_start + cells).div_ceil(64);
        if owned.prediction_flags_bits.capacity() == 0 {
            owned
                .prediction_flags_bits
                .reserve_exact(owned.flags_bits.capacity());
        }
        if owned.prediction_flags_bits.len() < need_words {
            owned.prediction_flags_bits.resize(need_words, 0);
        } else {
            clear_bits_range(&mut owned.prediction_flags_bits, bit_start, cells);
        }
        copy_bits_range(
            &owned.flags_bits,
            &mut owned.prediction_flags_bits,
            bit_start,
            cells,
        );
        for channel in 0..channels {
            let ch_bit = bit_start + channel * products;
            if !grid[channel] {
                set_bits_range(&mut owned.flags_bits, ch_bit, products);
            }
            if !prediction[channel] {
                set_bits_range(&mut owned.prediction_flags_bits, ch_bit, products);
            }
        }
    }

    /// Whether separate per-channel prediction flags are stored in this block.
    #[must_use]
    pub fn has_separate_prediction_flags(&self) -> bool {
        match &self.storage {
            BlockStorage::Owned(block) => !block.prediction_flags_bits.is_empty(),
            BlockStorage::Shared { payload, .. } => payload.has_separate_prediction_flags(),
        }
    }

    /// Domain projection of `(domain, index)`.
    #[must_use]
    pub(crate) fn projection(&self, domain: usize, index: usize) -> DomainProjection {
        match &self.storage {
            BlockStorage::Owned(block) => block.projections[index * block.domains + domain],
            BlockStorage::Shared { payload, .. } => payload.projection(domain, index),
        }
    }

    /// The row as the final model predictor reads it.
    #[must_use]
    pub fn prediction_row(&self, domain: usize, index: usize) -> NativeRow<'_> {
        match &self.storage {
            BlockStorage::Owned(block) => block.prediction_row(domain, index),
            BlockStorage::Shared { payload, .. } => payload.prediction_row(domain, index),
        }
    }

    /// Order the rows for locality: by antenna pair, a baseline's rows in
    /// arrival order (time order for a MeasurementSet). Appending a row
    /// returns the block to arrival order.
    ///
    /// On a shared [`CompactBlockPayload`], baseline locality order was
    /// precomputed when the block was frozen, so this activates it in O(1).
    pub fn order_rows_by_baseline(&mut self) {
        match &mut self.storage {
            BlockStorage::Owned(block) => {
                let rows = &block.rows;
                block.order.clear();
                block.order.extend(0..rows.len() as u32);
                block
                    .order
                    .sort_unstable_by_key(|&index| (rows[index as usize].context.antennas, index));
            }
            BlockStorage::Shared { ordered, .. } => {
                *ordered = true;
            }
        }
    }

    /// The index of the row at `position` of the locality order: the row
    /// itself in arrival order.
    #[inline]
    #[must_use]
    pub fn ordered_row(&self, position: usize) -> usize {
        match &self.storage {
            BlockStorage::Owned(block) => block
                .order
                .get(position)
                .map_or(position, |&index| index as usize),
            BlockStorage::Shared { payload, ordered } => {
                if *ordered {
                    payload.ordered_row(position)
                } else {
                    position
                }
            }
        }
    }

    /// Number of rows.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        match &self.storage {
            BlockStorage::Owned(block) => block.rows.len(),
            BlockStorage::Shared { payload, .. } => payload.len(),
        }
    }

    /// Whether the block holds no rows.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Image domains each row is projected on.
    #[inline]
    #[must_use]
    pub fn domains(&self) -> usize {
        match &self.storage {
            BlockStorage::Owned(block) => block.domains,
            BlockStorage::Shared { payload, .. } => payload.domains(),
        }
    }

    /// Selected channels per row.
    #[inline]
    #[must_use]
    pub fn channels(&self) -> usize {
        match &self.storage {
            BlockStorage::Owned(block) => block.channels(),
            BlockStorage::Shared { payload, .. } => payload.channels(),
        }
    }

    /// Selected correlations per row.
    #[inline]
    #[must_use]
    pub fn correlations(&self) -> usize {
        match &self.storage {
            BlockStorage::Owned(block) => block.correlations(),
            BlockStorage::Shared { payload, .. } => payload.correlations(),
        }
    }

    /// Native channel index of each selected channel.
    #[inline]
    #[must_use]
    pub fn channel_indices(&self) -> &[u32] {
        match &self.storage {
            BlockStorage::Owned(block) => &block.channel_indices,
            BlockStorage::Shared { payload, .. } => payload.channel_indices(),
        }
    }

    /// Correlation index of each selected correlation.
    #[inline]
    #[must_use]
    pub fn correlation_indices(&self) -> &[u32] {
        match &self.storage {
            BlockStorage::Owned(block) => &block.correlation_indices,
            BlockStorage::Shared { payload, .. } => payload.correlation_indices(),
        }
    }

    /// Header of row `index`.
    #[inline]
    #[must_use]
    pub fn header(&self, index: usize) -> &NativeRowHeader {
        match &self.storage {
            BlockStorage::Owned(block) => &block.rows[index],
            BlockStorage::Shared { payload, .. } => payload.header(index),
        }
    }

    /// Selected partition ordinal of this block ([`Self::set_partition`]).
    #[inline]
    #[must_use]
    pub fn partition(&self) -> u32 {
        match &self.storage {
            BlockStorage::Owned(block) => block.partition,
            BlockStorage::Shared { payload, .. } => payload.partition(),
        }
    }

    /// Row `index` as the operator of image domain `domain` reads it.
    #[inline]
    #[must_use]
    pub fn row(&self, domain: usize, index: usize) -> NativeRow<'_> {
        match &self.storage {
            BlockStorage::Owned(block) => block.row(domain, index),
            BlockStorage::Shared { payload, .. } => payload.row(domain, index),
        }
    }
}

/// The row at `position`: of the block's locality order when `ordered`
/// ([`NativeBlock::ordered_row`]), else the row itself.
pub(super) fn row_at(block: &NativeBlock, ordered: bool, position: usize) -> usize {
    if ordered {
        block.ordered_row(position)
    } else {
        position
    }
}

/// The first native cell of the row at `position` of a block of `channels`
/// channels.
pub(super) fn cell_of(position: usize, channels: usize) -> u32 {
    u32::try_from(position * channels).expect("a block's native cells fit u32 indices")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(antennas: [u32; 2], row: u64) -> NativeRowHeader {
        NativeRowHeader {
            selection_centres_hz: None,
            row_flag: false,
            context: RowContext {
                native_frequency_ratio: 1.0,
                original_uvw_m: None,
                time_s: row as f64,
                antennas,
                antenna_types: [0, 0],
                parallactic_angle_rad: [0.0, 0.0],
                field: 0,
                spectral_window: 0,
            },
            field_row: row,
            address: RowAddress {
                physical_row: row,
                data_description: 0,
            },
        }
    }

    /// The locality order is a permutation of the rows that groups each
    /// baseline and keeps its rows in arrival order; appending a row
    /// returns the block to arrival order.
    #[test]
    fn rows_ordered_by_baseline_keep_each_baselines_arrival_order() {
        let baselines = [[0, 1], [0, 2], [1, 2]];
        let mut block = NativeBlock::default();
        block.reset(1, &[0], &[0]);
        let projection = DomainProjection {
            row_flag: false,
            uvw_m: [0.0; 3],
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
        };
        let push = |block: &mut NativeBlock, row: u64| {
            block.push_row(
                header(baselines[row as usize % 3], row),
                &[projection],
                &[1.0e9],
                &[Complex32::default()],
                &[1.0],
                &[false],
            );
        };
        for row in 0..9 {
            push(&mut block, row);
        }
        assert_eq!(block.ordered_row(4), 4, "arrival order until ordered");
        block.order_rows_by_baseline();
        let ordered = (0..9)
            .map(|position| block.ordered_row(position))
            .collect::<Vec<_>>();
        assert_eq!(ordered, [0, 3, 6, 1, 4, 7, 2, 5, 8]);
        // Shared compact payload preserves the exact same ordering behavior.
        let payload = Arc::new(CompactBlockPayload::from_block(&block));
        let mut shared = NativeBlock::default();
        shared.attach_shared(payload);
        assert_eq!(
            shared.ordered_row(4),
            4,
            "attach_shared starts in arrival order"
        );
        shared.order_rows_by_baseline();
        let shared_ordered = (0..9)
            .map(|position| shared.ordered_row(position))
            .collect::<Vec<_>>();
        assert_eq!(shared_ordered, ordered);

        push(&mut block, 9);
        assert_eq!(block.ordered_row(1), 1, "appending restores arrival order");
    }

    /// A writing block grids and predicts the same rows under separate
    /// channel selections, and both 1-bit flag buffers fit its admitted shape.
    #[test]
    fn prediction_and_gridding_selections_are_separate_and_charged() {
        let shape = BlockShape {
            rows: 16,
            spectrum: RowSpectrum::evenly_spaced(4),
            correlations: 2,
            domains: 1,
        };
        let mut block = NativeBlock::with_capacity(shape);
        let projection = DomainProjection {
            row_flag: false,
            uvw_m: [0.0; 3],
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
        };
        for _ in 0..2 {
            block.reset(1, &[0, 1, 2, 3], &[0, 1]);
            for index in 0..shape.rows {
                block.push_row(
                    header([0, 1], index as u64),
                    &[projection],
                    &[1.0, 2.0, 3.0, 4.0],
                    &[Complex32::default(); 8],
                    &[1.0; 8],
                    &[false, true, false, false, false, false, false, false],
                );
                block.separate_last_row_selection(
                    &[true, false, true, false],
                    &[false, true, true, false],
                );
            }
            assert_eq!(
                block.row(0, 0).flags.to_vec(),
                &[false, true, true, true, false, false, true, true]
            );
            assert_eq!(
                block.prediction_row(0, 0).flags.to_vec(),
                &[true, true, false, false, false, false, true, true]
            );
            assert!(
                block.capacity_bytes() <= shape.bytes(),
                "{} > {}",
                block.capacity_bytes(),
                shape.bytes()
            );
        }
    }

    /// Native frequency factors and the full selected spacing survive
    /// restriction and separate model flags. The admitted block includes
    /// the per-row frequency metadata.
    #[test]
    fn native_frequency_metadata_is_retained_and_charged_per_row() {
        let shape = BlockShape {
            rows: 64,
            spectrum: RowSpectrum::evenly_spaced(2),
            correlations: 2,
            domains: 1,
        };
        let mut block = NativeBlock::with_capacity(shape);
        block.reset(1, &[0, 1], &[0, 1]);
        let projection = DomainProjection {
            row_flag: false,
            uvw_m: [0.0; 3],
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
        };
        for index in 0..shape.rows {
            let mut row = header([0, 1], index as u64);
            row.context.native_frequency_ratio = 1.0 + index as f64 * 1.0e-6;
            row.selection_centres_hz = Some([1.0e9, 1.0e9 + 1.0e6 + index as f64]);
            block.push_row(
                row,
                &[projection],
                &[1.0e9, 1.1e9],
                &[Complex32::default(); 4],
                &[1.0; 4],
                &[false; 4],
            );
            block.separate_last_row_selection(&[true; 2], &[true; 2]);
        }
        for index in 0..shape.rows {
            assert_eq!(
                block.row(0, index).context.native_frequency_ratio,
                1.0 + index as f64 * 1.0e-6
            );
            let spacing = Some([1.0e9, 1.0e9 + 1.0e6 + index as f64]);
            assert_eq!(block.row(0, index).selection_centres_hz, spacing);
            assert_eq!(block.prediction_row(0, index).selection_centres_hz, spacing);
        }
        assert!(
            block.capacity_bytes() <= shape.bytes(),
            "{} > {}",
            block.capacity_bytes(),
            shape.bytes()
        );
    }

    /// Rows that share the spectrum and samples read exactly as the same
    /// rows pushed whole, on every domain, and a block made for them holds
    /// no more than [`BlockShape::shared_bytes`] however many it takes.
    #[test]
    fn shared_rows_read_as_rows_pushed_whole() {
        let (channels, correlations, domains, rows) = (5, 2, 2, 7);
        let frequencies = [1.0e9, 1.1e9, 1.2e9, 1.3e9, 1.4e9];
        let channel_indices = [0, 1, 2, 3, 4];
        let correlation_indices = [0, 3];
        let cells = channels * correlations;
        let shape = BlockShape {
            rows,
            spectrum: RowSpectrum::evenly_spaced(channels),
            correlations,
            domains,
        };
        let projections = |row: usize| {
            [0, 1].map(|domain| DomainProjection {
                row_flag: false,
                uvw_m: [row as f64, domain as f64, 0.5],
                phase_shift_m: 0.25 * domain as f64,
                pointing_offset_rad: [0.0; 2],
            })
        };
        let mut whole = NativeBlock::with_capacity(shape);
        whole.reset(domains, &channel_indices, &correlation_indices);
        let mut shared = NativeBlock::shared_with_capacity(shape);
        for _ in 0..2 {
            shared.reset_shared(
                domains,
                &channel_indices,
                &correlation_indices,
                &frequencies,
            );
            for row in 0..rows {
                shared.push_shared_row(header([0, row as u32 + 1], row as u64), &projections(row));
            }
        }
        for row in 0..rows {
            whole.push_row(
                header([0, row as u32 + 1], row as u64),
                &projections(row),
                &frequencies,
                &vec![Complex32::default(); cells],
                &vec![1.0; cells],
                &vec![false; cells],
            );
        }
        assert_eq!(shared.len(), rows);
        for row in 0..rows {
            for domain in 0..domains {
                let (a, b) = (whole.row(domain, row), shared.row(domain, row));
                assert_eq!(a.uvw_m, b.uvw_m, "row {row}, domain {domain}");
                assert_eq!(a.phase_shift_m, b.phase_shift_m);
                assert_eq!(a.frequencies_hz, b.frequencies_hz);
                assert_eq!(a.values, b.values);
                assert_eq!(
                    a.weights.to_vec(channels, correlations),
                    b.weights.to_vec(channels, correlations)
                );
                assert_eq!(a.flags, b.flags);
                assert_eq!(a.context.antennas, b.context.antennas);
                assert_eq!(a.row_flag, b.row_flag);
            }
        }
        assert!(
            shared.capacity_bytes() <= shape.shared_bytes(),
            "{} against {}",
            shared.capacity_bytes(),
            shape.shared_bytes()
        );
        assert!(shape.shared_bytes() < shape.bytes());
    }

    #[test]
    fn compact_layout_reduces_vla_4pol_64ch_and_512ch_block_ram_by_over_45_percent() {
        for channels in [64usize, 512] {
            let shape = BlockShape {
                rows: 1000,
                spectrum: RowSpectrum::evenly_spaced(channels),
                correlations: 4,
                domains: 1,
            };
            let compact = CompactBlockLayout {
                shape,
                max_spectra: 3,
                channel_constant_weights: true,
                separate_prediction_flags: false,
            };
            let legacy_bytes = {
                let cells = channels * 4;
                let per_row = size_of::<NativeRowHeader>()
                    + size_of::<u32>()
                    + size_of::<DomainProjection>()
                    + channels * size_of::<f64>()
                    + cells * (size_of::<Complex32>() + size_of::<f32>() + 2 * size_of::<bool>());
                (shape.rows * per_row + (channels + 4) * size_of::<u32>()) as u64
            };
            assert!(
                compact.bytes() * 100 <= legacy_bytes * 55,
                "ch={channels}: compact={} legacy={} (ratio={:.3})",
                compact.bytes(),
                legacy_bytes,
                compact.bytes() as f64 / legacy_bytes as f64
            );
            let block = NativeBlock::with_layout(compact);
            assert_eq!(block.capacity_bytes(), compact.bytes());
        }
    }
}
