// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read at most two weight columns per mixed batch. Keep each source's
//! rows in their original order. Read spectra into the front of the
//! admitted target and expand backwards without another spectral buffer.

use super::super::Msv2WeightSelection;
use super::{IoCounters, ObservationError, ReadJob, invalid};

pub(super) struct Split<'a> {
    selection: &'a Msv2WeightSelection,
    start: usize,
    present: &'a [usize],
    rows: Vec<usize>,
    spectra: usize,
    scalar: Vec<f32>,
    stored: usize,
    width: usize,
}

impl<'a> Split<'a> {
    pub(super) fn new(
        (selection, start): (&'a Msv2WeightSelection, usize),
        rows: &[usize],
        present: &'a [usize],
        stored: usize,
        channels: usize,
    ) -> Self {
        let mut ordered = Vec::with_capacity(rows.len());
        let matching = |spectral| {
            rows.iter()
                .zip(present)
                .filter(move |&(_, &sample)| selection.spectral(start, sample) == spectral)
                .map(|(&row, _)| row)
        };
        ordered.extend(matching(true));
        let spectra = ordered.len();
        ordered.extend(matching(false));
        Self {
            selection,
            start,
            present,
            rows: ordered,
            spectra,
            scalar: Vec::with_capacity((rows.len() - spectra) * stored),
            stored,
            width: stored * channels,
        }
    }

    pub(super) fn jobs<'b>(
        &'b mut self,
        target: &'b mut Vec<f32>,
        counters: &mut IoCounters,
    ) -> impl Iterator<Item = ReadJob<'b>> {
        let (spectral, scalar) = self.rows.split_at(self.spectra);
        target.resize(self.present.len() * self.width, 0.0);
        counters.read_calls += usize::from(!spectral.is_empty() && !scalar.is_empty());
        let spectra = (!spectral.is_empty()).then_some(ReadJob::Weights2DSlab {
            column: "WEIGHT_SPECTRUM",
            rows: spectral,
            dst: &mut target[..self.spectra * self.width],
        });
        let scalar = (!scalar.is_empty()).then_some(ReadJob::Weights1D {
            column: "WEIGHT",
            rows: scalar,
            dst: &mut self.scalar,
        });
        [spectra, scalar].into_iter().flatten()
    }

    pub(super) fn expand(
        &self,
        target: &mut [f32],
        counters: &mut IoCounters,
    ) -> Result<(), ObservationError> {
        let mut remaining = self.spectra;
        if self.scalar.len() != (self.rows.len() - remaining) * self.stored {
            return Err(invalid("WEIGHT does not match the stored correlations"));
        }
        for (index, &sample) in self.present.iter().enumerate().rev() {
            if remaining == index + 1 {
                break;
            }
            let dst = index * self.width;
            if self.selection.spectral(self.start, sample) {
                remaining -= 1;
                let src = remaining * self.width;
                target.copy_within(src..src + self.width, dst);
            } else {
                let src = (index - remaining) * self.stored;
                let hand = &self.scalar[src..src + self.stored];
                for channel in target[dst..dst + self.width].chunks_exact_mut(self.stored) {
                    channel.copy_from_slice(hand);
                }
            }
            counters.copied_elements += self.width;
        }
        Ok(())
    }
}
