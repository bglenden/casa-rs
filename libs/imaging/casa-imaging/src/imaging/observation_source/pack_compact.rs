// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct zero-copy packing into [`CompactBlockPayload`] for pass-1 visibility
//! cache recording, avoiding a copy through a reusable [`NativeBlock`].

use casa_imaging_runtime::pass::{
    CompactBlockPayload, CompactWeights, DomainProjection, NativeBlock, NativeRowHeader,
    SourceError, pack_bits,
};
use num_complex::Complex32;

use super::pack::Layout;

/// Exact-sized builder packing rows directly into a [`CompactBlockPayload`]
/// without staging through a reusable [`NativeBlock`].
pub(super) struct CompactPack {
    partition: u32,
    domains: usize,
    channel_indices: Vec<u32>,
    correlation_indices: Vec<u32>,
    rows: Vec<NativeRowHeader>,
    projections: Vec<DomainProjection>,
    freq_spectra: Vec<f64>,
    freq_row_offsets: Vec<u32>,
    values: Vec<Complex32>,
    weights: Vec<f32>,
    per_pol_weights: bool,
    flags_bits: Vec<u64>,
}

impl CompactPack {
    pub(super) fn new(
        partition: u32,
        domains: usize,
        layout: &Layout,
        kept_rows: usize,
        max_times: usize,
        per_pol_weights: bool,
    ) -> Self {
        let channels = layout.channel_indices().len();
        let correlations = layout.correlation_indices().len();
        let cells = channels * correlations;
        let total_cells = kept_rows * cells;
        let max_spectra = max_times.min(kept_rows);
        let weight_cap = if per_pol_weights {
            kept_rows * correlations
        } else {
            total_cells
        };
        Self {
            partition,
            domains,
            channel_indices: layout.channel_indices().to_vec(),
            correlation_indices: layout.correlation_indices().to_vec(),
            rows: Vec::with_capacity(kept_rows),
            projections: Vec::with_capacity(kept_rows * domains),
            freq_spectra: Vec::with_capacity(max_spectra * channels),
            freq_row_offsets: Vec::with_capacity(kept_rows),
            values: Vec::with_capacity(total_cells),
            weights: Vec::with_capacity(weight_cap),
            per_pol_weights,
            flags_bits: vec![0u64; total_cells.div_ceil(64)],
        }
    }

    pub(super) fn push_row_with_scratch(
        &mut self,
        header: NativeRowHeader,
        projections: &[DomainProjection],
        frequencies_hz: &[f64],
        flag_scratch: &mut Vec<bool>,
        fill: impl FnOnce(&mut [Complex32], &mut [f32], &mut [bool]) -> Result<(), SourceError>,
    ) -> Result<(), SourceError> {
        let channels = self.channel_indices.len();
        let correlations = self.correlation_indices.len();
        let cells = channels * correlations;
        let weight_len = if self.per_pol_weights {
            correlations
        } else {
            cells
        };
        let value_start = self.values.len();
        let weight_start = self.weights.len();
        self.values
            .resize(value_start + cells, Complex32::default());
        self.weights.resize(weight_start + weight_len, 0.0);
        flag_scratch.clear();
        flag_scratch.resize(cells, false);
        if let Err(error) = fill(
            &mut self.values[value_start..],
            &mut self.weights[weight_start..],
            flag_scratch,
        ) {
            self.values.truncate(value_start);
            self.weights.truncate(weight_start);
            return Err(error);
        }
        let bit_start = self.rows.len() * cells;
        pack_bits(flag_scratch, &mut self.flags_bits, bit_start);
        let reuse = self.freq_row_offsets.last().copied().filter(|&off| {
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
        self.freq_row_offsets.push(offset);
        self.rows.push(header);
        self.projections.extend_from_slice(projections);
        Ok(())
    }

    pub(super) fn into_payload(self) -> CompactBlockPayload {
        let rows_len = self.rows.len();
        let channels = self.channel_indices.len();
        let correlations = self.correlation_indices.len();
        let weights = if self.per_pol_weights {
            CompactWeights::from_per_pol_vec(self.weights, rows_len, correlations)
        } else {
            CompactWeights::from_full_vec(self.weights, rows_len, channels, correlations)
        };
        CompactBlockPayload::from_parts(
            self.partition,
            self.domains,
            self.channel_indices.into_boxed_slice(),
            self.correlation_indices.into_boxed_slice(),
            self.rows.into_boxed_slice(),
            self.projections.into_boxed_slice(),
            self.freq_spectra.into_boxed_slice(),
            self.freq_row_offsets.into_boxed_slice(),
            self.values.into_boxed_slice(),
            weights,
            self.flags_bits.into_boxed_slice(),
            None,
        )
    }
}

pub(super) enum PackSink<'a> {
    Owned(&'a mut NativeBlock),
    Compact(&'a mut CompactPack),
}

impl PackSink<'_> {
    pub(super) fn push_row_with_scratch(
        &mut self,
        header: NativeRowHeader,
        projections: &[DomainProjection],
        frequencies_hz: &[f64],
        flag_scratch: &mut Vec<bool>,
        fill: impl FnOnce(&mut [Complex32], &mut [f32], &mut [bool]) -> Result<(), SourceError>,
    ) -> Result<(), SourceError> {
        match self {
            Self::Owned(block) => {
                block.push_row_with_scratch(header, projections, frequencies_hz, flag_scratch, fill)
            }
            Self::Compact(compact) => compact.push_row_with_scratch(
                header,
                projections,
                frequencies_hz,
                flag_scratch,
                fill,
            ),
        }
    }

    pub(super) fn separate_last_row_selection(&mut self, grid: &[bool], prediction: &[bool]) {
        if let Self::Owned(block) = self {
            block.separate_last_row_selection(grid, prediction);
        }
    }
}
