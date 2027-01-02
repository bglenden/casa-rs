// SPDX-License-Identifier: LGPL-3.0-or-later
//! The saved additive field of `setnoise(OTF=False)`: reused on every corrupt.
use casa_calibration::table::SimulatedNoiseSolution;
use casa_imaging_runtime::Reservation;
use casa_numerics::cell_noise::CellNoise;
use num_complex::Complex32;

#[derive(Debug)]
struct Chunk {
    time: f64,
    field: i32,
    scan: u32,
    offset: usize,
}
#[derive(Debug)]
struct Window {
    channels: usize,
    chunks: Vec<Chunk>,
}

impl Window {
    fn nearest_chunk(&self, time: f64, scan: usize) -> Option<&Chunk> {
        let chunks = if self.chunks.first()?.scan == u32::MAX {
            &self.chunks[..]
        } else {
            let start = self
                .chunks
                .partition_point(|chunk| (chunk.scan as usize) < scan);
            let end = self
                .chunks
                .partition_point(|chunk| chunk.scan as usize <= scan);
            &self.chunks[start..end]
        };
        let after = chunks.partition_point(|chunk| chunk.time < time);
        let index = match (after.checked_sub(1), chunks.get(after)) {
            (Some(before), Some(later)) if later.time - time < time - chunks[before].time => after,
            (Some(before), _) => before,
            _ => 0,
        };
        chunks.get(index)
    }
}

/// A complete A Noise field, with its storage admitted before construction.
#[derive(Debug)]
pub(crate) struct OfflineNoise {
    pub(crate) metadata: casa_calibration::table::SimulatedTableMetadata,
    pub(crate) antennas: usize,
    windows: Vec<Window>,
    values: Vec<Complex32>,
    chunks: usize,
    _reservation: Reservation,
}

fn baseline_count_u64(antennas: usize) -> u64 {
    let a = antennas as u64;
    if a.is_multiple_of(2) {
        (a / 2).saturating_mul(a.saturating_add(1))
    } else {
        a.saturating_mul(a / 2 + 1)
    }
}

impl OfflineNoise {
    pub(crate) fn bytes(antennas: usize, counts: &[usize], channels: &[usize]) -> u64 {
        let baselines = baseline_count_u64(antennas);
        let values = counts.iter().zip(channels).fold(0_u64, |acc, (&n, &c)| {
            acc.saturating_add(
                (n as u64)
                    .saturating_mul(baselines)
                    .saturating_mul(c as u64)
                    .saturating_mul(4),
            )
        });
        let chunk_count = counts
            .iter()
            .fold(0_u64, |acc, &n| acc.saturating_add(n as u64));
        (counts.len() as u64)
            .saturating_mul(size_of::<Window>() as u64)
            .saturating_add(chunk_count.saturating_mul(size_of::<Chunk>() as u64))
            .saturating_add(values.saturating_mul(size_of::<Complex32>() as u64))
            .saturating_add(1024)
    }

    pub(crate) fn new(
        antennas: usize,
        counts: &[usize],
        channels: &[usize],
        reservation: Reservation,
        metadata: casa_calibration::table::SimulatedTableMetadata,
    ) -> Self {
        let baselines = antennas * (antennas + 1) / 2;
        let values = counts
            .iter()
            .zip(channels)
            .map(|(n, c)| n * baselines * c * 4)
            .sum();
        Self {
            metadata,
            antennas,
            windows: counts
                .iter()
                .zip(channels)
                .map(|(&count, &channels)| Window {
                    channels,
                    chunks: Vec::with_capacity(count),
                })
                .collect(),
            values: Vec::with_capacity(values),
            chunks: 0,
            _reservation: reservation,
        }
    }

    pub(crate) fn push(&mut self, window: usize, time: f64, field: i32, seed: i32, sigma: f32) {
        let channels = self.windows[window].channels;
        let baselines = self.antennas * (self.antennas + 1) / 2;
        let offset = self.values.len();
        self.values
            .resize(offset + baselines * channels * 4, Complex32::new(0., 0.));
        let noise = CellNoise::new([seed as u32, super::PURPOSE_THERMAL_NOISE << 24], sigma);
        for p in 0..self.antennas {
            for q in p..self.antennas {
                let baseline = self.baseline(p, q);
                let begin = offset + baseline * channels * 4;
                let row = (self.chunks as u64)
                    .wrapping_mul(baselines as u64)
                    .wrapping_add(baseline as u64);
                noise.add_to_row(
                    row,
                    p == q,
                    4,
                    &mut self.values[begin..begin + channels * 4],
                );
            }
        }
        self.windows[window].chunks.push(Chunk {
            time,
            field,
            scan: u32::MAX,
            offset,
        });
        self.chunks += 1;
    }

    pub(crate) fn sorted(mut self) -> Self {
        for window in &mut self.windows {
            window.chunks.sort_unstable_by(|a, b| {
                a.scan
                    .cmp(&b.scan)
                    .then(a.time.total_cmp(&b.time))
                    .then(a.offset.cmp(&b.offset))
            });
        }
        let chunk_bytes = self.windows.iter().fold(0_u64, |acc, w| {
            acc.saturating_add(
                (w.chunks.capacity() as u64).saturating_mul(size_of::<Chunk>() as u64),
            )
        });
        let kept = (self.windows.capacity() as u64)
            .saturating_mul(size_of::<Window>() as u64)
            .saturating_add(chunk_bytes)
            .saturating_add(
                (self.values.capacity() as u64).saturating_mul(size_of::<Complex32>() as u64),
            )
            .saturating_add(1024);
        self._reservation
            .retain(kept.min(self._reservation.memory()));
        self
    }

    /// Fill one admitted A-table integration from supplied baseline values.
    /// A failed callback leaves the partially formed field unrecorded.
    pub(crate) fn push_with<E>(
        &mut self,
        window: usize,
        time: f64,
        field: i32,
        scan: usize,
        mut fill: impl FnMut(usize, usize, &mut [Complex32]) -> Result<(), E>,
    ) -> Result<(), E> {
        let channels = self.windows[window].channels;
        let baselines = self.antennas * (self.antennas + 1) / 2;
        let offset = self.values.len();
        self.values
            .resize(offset + baselines * channels * 4, Complex32::new(0., 0.));
        for p in 0..self.antennas {
            for q in p..self.antennas {
                let begin = offset + self.baseline(p, q) * channels * 4;
                if let Err(error) = fill(p, q, &mut self.values[begin..begin + channels * 4]) {
                    self.values.truncate(offset);
                    return Err(error);
                }
            }
        }
        self.windows[window].chunks.push(Chunk {
            time,
            field,
            scan: scan as u32,
            offset,
        });
        self.chunks += 1;
        Ok(())
    }

    pub(crate) fn covers(&self, window: usize) -> bool {
        self.windows
            .get(window)
            .is_some_and(|w| !w.chunks.is_empty())
    }

    fn baseline(&self, p: usize, q: usize) -> usize {
        p * self.antennas - p * (p + 1) / 2 + q
    }

    fn baseline_channels(
        &self,
        (window, time, scan): (usize, f64, usize),
        (p, q): (usize, usize),
        first_channel: usize,
    ) -> Option<(&[Complex32], bool)> {
        let window = self.windows.get(window)?;
        let chunk = window.nearest_chunk(time, scan)?;
        if p >= self.antennas || q >= self.antennas || first_channel >= window.channels {
            return None;
        }
        let reverse = p > q;
        let offset = chunk.offset + self.baseline(p.min(q), p.max(q)) * window.channels * 4;
        let end = offset + window.channels * 4;
        Some((&self.values[offset + first_channel * 4..end], reverse))
    }

    pub(crate) fn add_to_cell_channels(
        &self,
        query: (usize, f64, usize),
        antennas: (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
    ) {
        self.add_scaled_to_cell_channels(query, antennas, receptors, first_channel, cell, |_| 1.);
    }

    /// Apply admitted inverse baseline factors to an additive contribution,
    /// starting at `first_channel`.
    pub(crate) fn multiply_cell_channels(
        &self,
        query: (usize, f64, usize),
        antennas: (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
    ) {
        if receptors.is_empty() {
            return;
        }
        let Some((values, reverse)) = self.baseline_channels(query, antennas, first_channel) else {
            return;
        };
        for (sample, channel_values) in cell
            .chunks_exact_mut(receptors.len())
            .zip(values.as_chunks::<4>().0)
        {
            for (value, &[r1, r2]) in sample.iter_mut().zip(receptors) {
                let parameter = if reverse { 2 * r2 + r1 } else { 2 * r1 + r2 };
                let factor = channel_values[parameter];
                *value *= if reverse { factor.conj() } else { factor };
            }
        }
    }

    pub(crate) fn add_scaled_to_cell_channels(
        &self,
        query: (usize, f64, usize),
        antennas: (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
        sigma: impl Fn(usize) -> f32,
    ) {
        if receptors.is_empty() {
            return;
        }
        let Some((values, reverse)) = self.baseline_channels(query, antennas, first_channel) else {
            return;
        };
        for (offset, (sample, channel_values)) in cell
            .chunks_exact_mut(receptors.len())
            .zip(values.as_chunks::<4>().0)
            .enumerate()
        {
            let channel_sigma = sigma(first_channel + offset);
            for (value, &[r1, r2]) in sample.iter_mut().zip(receptors) {
                let parameter = if reverse { 2 * r2 + r1 } else { 2 * r1 + r2 };
                let noise = channel_values[parameter];
                // VisEquation corrects zero DATA by A before adding the model.
                *value -= (if reverse { noise.conj() } else { noise }) * channel_sigma;
            }
        }
    }

    pub(crate) fn table_rows(&self) -> u64 {
        (self.chunks as u64).saturating_mul(baseline_count_u64(self.antennas))
    }
    pub(crate) fn table_values(&self) -> u64 {
        self.values.len() as u64
    }

    pub(crate) fn solutions(&self) -> impl Iterator<Item = SimulatedNoiseSolution> + '_ {
        self.windows
            .iter()
            .enumerate()
            .flat_map(move |(id, window)| {
                window.chunks.iter().flat_map(move |chunk| {
                    (0..self.antennas).flat_map(move |p| {
                        (p..self.antennas).map(move |q| {
                            let offset = chunk.offset + self.baseline(p, q) * window.channels * 4;
                            SimulatedNoiseSolution {
                                time_s: chunk.time,
                                field_id: chunk.field,
                                spectral_window_id: id as i32,
                                antennas: [p as i32, q as i32],
                                values: self.values[offset..offset + window.channels * 4]
                                    .as_chunks::<4>()
                                    .0
                                    .to_vec(),
                            }
                        })
                    })
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supplied_noise_keeps_overlapping_scan_context() {
        let window = Window {
            channels: 1,
            chunks: vec![
                Chunk {
                    time: 5.,
                    field: 0,
                    scan: 0,
                    offset: 0,
                },
                Chunk {
                    time: 15.,
                    field: 0,
                    scan: 0,
                    offset: 4,
                },
                Chunk {
                    time: 5.,
                    field: 1,
                    scan: 1,
                    offset: 8,
                },
                Chunk {
                    time: 15.,
                    field: 1,
                    scan: 1,
                    offset: 12,
                },
            ],
        };
        assert_eq!(window.nearest_chunk(5., 0).unwrap().offset, 0);
        assert_eq!(window.nearest_chunk(5., 1).unwrap().offset, 8);
        assert_eq!(window.nearest_chunk(12., 1).unwrap().offset, 12);
        assert!(window.nearest_chunk(5., 2).is_none());
    }

    #[test]
    fn push_with_rolls_back_values_on_error_and_reverses_baselines_with_conjugation() {
        let meta = casa_calibration::table::SimulatedTableMetadata {
            fields: 1,
            spectral_windows: 1,
        };
        let mut field = OfflineNoise::new(2, &[2], &[2], Reservation::none(), meta);
        let z = Complex32::new;
        field
            .push_with(0, 10.0, 0, 0, |p, q, values| {
                if (p, q) == (0, 1) {
                    // Channel 0: XX, XY, YX, YY; Channel 1: scaled by 2.
                    values[0] = z(1.0, 2.0);
                    values[1] = z(3.0, 4.0);
                    values[2] = z(5.0, 6.0);
                    values[3] = z(7.0, 8.0);
                    values[4] = z(2.0, -1.0);
                    values[5] = z(-3.0, 1.0);
                    values[6] = z(4.0, -2.0);
                    values[7] = z(5.0, -3.0);
                }
                Ok::<_, &str>(())
            })
            .expect("first chunk");
        let len_after_first = field.table_values();
        // A failing second push_with must leave values and chunk count unchanged.
        let err = field.push_with(0, 20.0, 0, 0, |p, q, values| {
            values.fill(z(99.0, 99.0));
            if (p, q) == (0, 1) {
                return Err("boom");
            }
            Ok(())
        });
        assert_eq!(err, Err("boom"));
        assert_eq!(field.table_values(), len_after_first);
        assert_eq!(field.table_rows(), 3);

        let field = field.sorted();
        let linear = [[0, 0], [0, 1], [1, 0], [1, 1]];
        // Reversed baseline (1, 0): V_10[r1, r2] = conj(V_01[r2, r1]), subtracted.
        let mut cell = [z(0.0, 0.0); 4];
        field.add_scaled_to_cell_channels((0, 10.0, 0), (1, 0), &linear, 1, &mut cell, |c| {
            assert_eq!(c, 1);
            2.0
        });
        assert_eq!(
            cell,
            [
                -z(2.0, 1.0) * 2.0,
                -z(4.0, 2.0) * 2.0,
                -z(-3.0, -1.0) * 2.0,
                -z(5.0, 3.0) * 2.0,
            ]
        );

        // Multiplication on reversed baseline also transposes and conjugates.
        let mut mult = [z(1.0, 0.0); 4];
        field.multiply_cell_channels((0, 10.0, 0), (1, 0), &linear, 0, &mut mult);
        assert_eq!(
            mult,
            [z(1.0, -2.0), z(5.0, -6.0), z(3.0, -4.0), z(7.0, -8.0)]
        );

        // Empty receptors and out-of-range first_channel are safe no-ops.
        let unchanged = [z(1.0, 1.0); 4];
        let mut empty_rec = unchanged;
        field.add_to_cell_channels((0, 10.0, 0), (0, 1), &[], 0, &mut empty_rec);
        field.multiply_cell_channels((0, 10.0, 0), (0, 1), &[], 0, &mut empty_rec);
        field.add_to_cell_channels((0, 10.0, 0), (0, 1), &linear, 2, &mut empty_rec);
        field.multiply_cell_channels((0, 10.0, 0), (0, 1), &linear, 2, &mut empty_rec);
        assert_eq!(empty_rec, unchanged);

        assert_eq!(OfflineNoise::bytes(usize::MAX, &[1], &[1]), u64::MAX);
    }
}
