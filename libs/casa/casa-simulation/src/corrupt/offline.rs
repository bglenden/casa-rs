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

impl OfflineNoise {
    pub(crate) fn bytes(antennas: usize, counts: &[usize], channels: &[usize]) -> u64 {
        let baselines = antennas * (antennas + 1) / 2;
        let values = counts
            .iter()
            .zip(channels)
            .map(|(n, c)| n * baselines * c * 4)
            .sum::<usize>();
        (counts.len() * size_of::<Window>()
            + counts.iter().sum::<usize>() * size_of::<Chunk>()
            + values * size_of::<Complex32>()
            + 1024) as u64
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
                noise.add_to_row(
                    (self.chunks * baselines + baseline) as u64,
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
        let kept = self.windows.capacity() * size_of::<Window>()
            + self
                .windows
                .iter()
                .map(|w| w.chunks.capacity() * size_of::<Chunk>())
                .sum::<usize>()
            + self.values.capacity() * size_of::<Complex32>()
            + 1024;
        self._reservation.retain(kept as u64);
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
                fill(p, q, &mut self.values[begin..begin + channels * 4])?;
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
        (window, time, scan): (usize, f64, usize),
        (p, q): (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
    ) {
        let Some(window) = self.windows.get(window) else {
            return;
        };
        let Some(chunk) = window.nearest_chunk(time, scan) else {
            return;
        };
        if p >= self.antennas || q >= self.antennas {
            return;
        }
        let reverse = p > q;
        let offset = chunk.offset + self.baseline(p.min(q), p.max(q)) * window.channels * 4;
        for (index, value) in cell.iter_mut().enumerate() {
            let [r1, r2] = receptors[index % receptors.len()];
            let channel = first_channel + index / receptors.len();
            let parameter = if reverse { 2 * r2 + r1 } else { 2 * r1 + r2 };
            let factor = self.values[offset + channel * 4 + parameter];
            *value *= if reverse { factor.conj() } else { factor };
        }
    }

    pub(crate) fn add_scaled_to_cell_channels(
        &self,
        (window, time, scan): (usize, f64, usize),
        antennas: (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
        sigma: impl Fn(usize) -> f32,
    ) {
        let Some(window) = self.windows.get(window).filter(|w| !w.chunks.is_empty()) else {
            return;
        };
        let Some(chunk) = window.nearest_chunk(time, scan) else {
            return;
        };
        let (p, q) = antennas;
        if p >= self.antennas || q >= self.antennas {
            return;
        }
        let reverse = p > q;
        let (p, q) = if reverse { (q, p) } else { (p, q) };
        let offset = chunk.offset + self.baseline(p, q) * window.channels * 4;
        for (index, value) in cell.iter_mut().enumerate() {
            let [r1, r2] = receptors[index % receptors.len()];
            let channel = first_channel + index / receptors.len();
            let parameter = if reverse { 2 * r2 + r1 } else { 2 * r1 + r2 };
            let noise = self.values[offset + channel * 4 + parameter];
            // VisEquation corrects zero DATA by A before adding the model.
            *value -= (if reverse { noise.conj() } else { noise }) * sigma(channel);
        }
    }

    pub(crate) fn table_rows(&self) -> u64 {
        (self.chunks * self.antennas * (self.antennas + 1) / 2) as u64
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
}
