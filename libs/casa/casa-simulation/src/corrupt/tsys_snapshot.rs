// SPDX-License-Identifier: LGPL-3.0-or-later
//! Original T/Tf noise-scale solutions, shared by output and later observations.
use casa_calibration::table::{
    SIMULATED_TABLE_ROW_BYTES, SIMULATED_TABLE_VALUE_BYTES, SimulatedJones, SimulatedSolution,
    SolutionValues,
};
use casa_core::Complex32;
use casa_imaging_runtime::Reservation;

#[derive(Debug)]
pub(crate) struct Chunk {
    pub(crate) time_s: f64,
    pub(crate) field: i32,
    pub(crate) window: i32,
    pub(crate) channels: usize,
    pub(crate) offset: usize,
}

#[derive(Debug)]
pub(crate) struct TsysSnapshot {
    pub(crate) metadata: casa_calibration::table::SimulatedTableMetadata,
    pub(crate) kind: SimulatedJones,
    pub(crate) antennas: usize,
    pub(crate) chunks: Vec<Chunk>,
    pub(crate) values: Vec<f32>,
    pub(crate) order: Vec<usize>,
    pub(crate) reservation: Reservation,
}

impl TsysSnapshot {
    pub(crate) fn finish_index(&mut self) {
        self.order.clear();
        self.order.extend(0..self.chunks.len());
        self.order.sort_unstable_by(|&a, &b| {
            let (a, b) = (&self.chunks[a], &self.chunks[b]);
            a.window
                .cmp(&b.window)
                .then(a.time_s.total_cmp(&b.time_s))
                .then(a.offset.cmp(&b.offset))
        });
    }

    pub(crate) fn covers(&self, window: usize) -> bool {
        let Ok(window) = i32::try_from(window) else {
            return false;
        };
        let at = self
            .order
            .partition_point(|&i| self.chunks[i].window < window);
        self.order
            .get(at)
            .is_some_and(|&i| self.chunks[i].window == window)
    }

    pub(crate) fn gains(&self, window: usize, time: f64, antennas: [usize; 2]) -> (&[f32], &[f32]) {
        let window = i32::try_from(window).expect("covered spectral window");
        let start = self
            .order
            .partition_point(|&i| self.chunks[i].window < window);
        let end = self
            .order
            .partition_point(|&i| self.chunks[i].window <= window);
        let order = &self.order[start..end];
        let after = order.partition_point(|&i| self.chunks[i].time_s < time);
        let nearest = match (after.checked_sub(1), order.get(after)) {
            (Some(before), Some(&later))
                if self.chunks[later].time_s - time < time - self.chunks[order[before]].time_s =>
            {
                after
            }
            (Some(before), _) => before,
            _ => 0,
        };
        let chunk = &self.chunks[order[nearest]];
        let gain = |antenna| {
            let begin = chunk.offset + antenna * chunk.channels;
            &self.values[begin..begin + chunk.channels]
        };
        (gain(antennas[0]), gain(antennas[1]))
    }

    pub(crate) fn solutions(&self) -> impl Iterator<Item = SimulatedSolution> + '_ {
        self.order.iter().flat_map(move |&index| {
            let chunk = &self.chunks[index];
            (0..self.antennas).map(move |antenna| {
                let offset = chunk.offset + antenna * chunk.channels;
                SimulatedSolution {
                    time_s: chunk.time_s,
                    field_id: chunk.field,
                    spectral_window_id: chunk.window,
                    antenna: antenna as i32,
                    values: SolutionValues::Channels(
                        self.values[offset..offset + chunk.channels]
                            .iter()
                            .map(|&gain| Complex32::new(gain, 0.))
                            .collect(),
                    ),
                }
            })
        })
    }

    pub(crate) fn write_bytes(&self) -> u64 {
        (self.chunks.len() as u64)
            .saturating_mul(self.antennas as u64)
            .saturating_mul(SIMULATED_TABLE_ROW_BYTES)
            .saturating_add((self.values.len() as u64).saturating_mul(SIMULATED_TABLE_VALUE_BYTES))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_calibration::table::SimulatedTableMetadata;

    #[test]
    fn solutions_are_ordered_by_window_then_time_and_finish_index_is_idempotent() {
        let mut snapshot = TsysSnapshot {
            metadata: SimulatedTableMetadata {
                fields: 1,
                spectral_windows: 2,
            },
            kind: SimulatedJones::ScalarGain,
            antennas: 2,
            chunks: vec![
                Chunk {
                    time_s: 0.0,
                    field: 0,
                    window: 0,
                    channels: 1,
                    offset: 0,
                },
                Chunk {
                    time_s: 10.0,
                    field: 0,
                    window: 1,
                    channels: 1,
                    offset: 2,
                },
                Chunk {
                    time_s: 20.0,
                    field: 0,
                    window: 0,
                    channels: 1,
                    offset: 4,
                },
            ],
            values: vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            order: Vec::new(),
            reservation: Reservation::none(),
        };
        snapshot.finish_index();
        snapshot.finish_index();
        assert_eq!(snapshot.order.len(), 3);
        let keys: Vec<(i32, f64, i32)> = snapshot
            .solutions()
            .map(|s| (s.spectral_window_id, s.time_s, s.antenna))
            .collect();
        assert_eq!(
            keys,
            vec![
                (0, 0.0, 0),
                (0, 0.0, 1),
                (0, 20.0, 0),
                (0, 20.0, 1),
                (1, 10.0, 0),
                (1, 10.0, 1),
            ]
        );
        assert!(snapshot.covers(0));
        assert!(snapshot.covers(1));
        assert!(!snapshot.covers(2));
        assert!(!snapshot.covers(usize::MAX));
    }

    #[test]
    fn write_bytes_saturates_on_huge_antennas() {
        let snapshot = TsysSnapshot {
            metadata: SimulatedTableMetadata {
                fields: 1,
                spectral_windows: 1,
            },
            kind: SimulatedJones::ScalarGain,
            antennas: usize::MAX,
            chunks: vec![
                Chunk {
                    time_s: 0.0,
                    field: 0,
                    window: 0,
                    channels: 1,
                    offset: 0,
                },
                Chunk {
                    time_s: 10.0,
                    field: 0,
                    window: 0,
                    channels: 1,
                    offset: 0,
                },
            ],
            values: Vec::new(),
            order: Vec::new(),
            reservation: Reservation::none(),
        };
        assert_eq!(snapshot.write_bytes(), u64::MAX);
    }
}
