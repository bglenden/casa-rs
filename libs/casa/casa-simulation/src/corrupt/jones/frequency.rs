// SPDX-License-Identifier: LGPL-3.0-or-later
//! A frequency-dependent table uses the same receptor equation per channel.
use super::*;

#[derive(Debug, Clone, PartialEq)]
pub(super) struct FrequencyValues<const N: usize = 2> {
    /// Antenna-major channel values within each solution block.
    pub(super) values: Vec<[Complex32; N]>,
    /// Block boundaries in values, including the final end boundary.
    offsets: Vec<usize>,
}
impl<const N: usize> FrequencyValues<N> {
    pub(super) fn bytes(&self) -> u64 {
        (self.values.capacity() as u64)
            .saturating_mul(size_of::<[Complex32; N]>() as u64)
            .saturating_add(
                (self.offsets.capacity() as u64).saturating_mul(size_of::<usize>() as u64),
            )
    }
}
impl FrequencyValues {
    #[allow(
        clippy::too_many_arguments,
        reason = "per-channel Jones application inputs"
    )]
    pub(super) fn apply(
        &self,
        kind: JonesKind,
        antennas: usize,
        block: usize,
        (p, q): (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
    ) {
        if receptors.is_empty() || antennas == 0 {
            return;
        }
        let start = self.offsets[block];
        let channels = (self.offsets[block + 1] - start) / antennas;
        for (channel, sample) in cell.chunks_exact_mut(receptors.len()).enumerate() {
            let channel = first_channel + channel;
            debug_assert!(channel < channels);
            let p = self.values[start + p * channels + channel];
            let q = self.values[start + q * channels + channel];
            if matches!(kind, JonesKind::Gain | JonesKind::SkyGain) {
                // Each factor is used once. Only a frequency-independent gain
                // can reuse a row's factors across channels.
                for (value, &[r1, r2]) in sample.iter_mut().zip(receptors) {
                    *value *= p[r1] * q[r2].conj();
                }
            } else {
                apply_receptors(kind, p, q, receptors, sample);
            }
        }
    }
}

impl FrequencyValues<4> {
    pub(super) fn apply_matrix(
        &self,
        antennas: usize,
        block: usize,
        (p, q): (usize, usize),
        receptors: &[[usize; 2]],
        first_channel: usize,
        cell: &mut [Complex32],
    ) {
        if receptors.is_empty() || antennas == 0 {
            return;
        }
        let start = self.offsets[block];
        let channels = (self.offsets[block + 1] - start) / antennas;
        // Circular-feed F is diagonal and also applies to one/two products.
        // Full-matrix operators are checked for four products before recording.
        if receptors.len() != 4 {
            for (channel, sample) in cell.chunks_exact_mut(receptors.len()).enumerate() {
                let channel = if channels == 1 {
                    0
                } else {
                    first_channel + channel
                };
                debug_assert!(channel < channels);
                let p = self.values[start + p * channels + channel];
                let q = self.values[start + q * channels + channel];
                for (value, &[r1, r2]) in sample.iter_mut().zip(receptors) {
                    *value *= p[3 * r1] * q[3 * r2].conj();
                }
            }
            return;
        }
        let positions: [usize; 4] = std::array::from_fn(|index| {
            receptors
                .iter()
                .position(|&pair| pair == [index / 2, index % 2])
                .expect("full Jones application requires four correlations")
        });
        for (channel, sample) in cell.chunks_exact_mut(receptors.len()).enumerate() {
            let channel = if channels == 1 {
                0
            } else {
                first_channel + channel
            };
            debug_assert!(channel < channels);
            let p = self.values[start + p * channels + channel];
            let q = self.values[start + q * channels + channel].map(|value| value.conj());
            let v = positions.map(|index| sample[index]);
            let left = [
                p[0] * v[0] + p[1] * v[2],
                p[0] * v[1] + p[1] * v[3],
                p[2] * v[0] + p[3] * v[2],
                p[2] * v[1] + p[3] * v[3],
            ];
            let output = [
                left[0] * q[0] + left[1] * q[1],
                left[0] * q[2] + left[1] * q[3],
                left[2] * q[0] + left[3] * q[1],
                left[2] * q[2] + left[3] * q[3],
            ];
            for (index, value) in positions.into_iter().zip(output) {
                sample[index] = value;
            }
        }
    }
}

pub(crate) fn applied_matrices(
    kind: JonesKind,
    antennas: usize,
    chunks: Chunks,
    values: Vec<[Complex32; 4]>,
    offsets: Vec<usize>,
) -> JonesTerm {
    debug_assert_eq!(offsets.len(), chunks.count as usize + 1);
    debug_assert_eq!(offsets.last().copied(), Some(values.len()));
    JonesTerm {
        kind,
        antennas,
        solutions: chunks.by_window,
        values: JonesValues::Matrices(FrequencyValues { values, offsets }),
    }
}

pub(crate) fn applied_frequency(
    kind: JonesKind,
    antennas: usize,
    chunks: Chunks,
    values: Vec<[Complex32; 2]>,
    offsets: Vec<usize>,
) -> JonesTerm {
    debug_assert_eq!(offsets.len(), chunks.count as usize + 1);
    debug_assert_eq!(offsets.last().copied(), Some(values.len()));
    JonesTerm {
        kind,
        antennas,
        solutions: chunks.by_window,
        values: JonesValues::Frequency(FrequencyValues { values, offsets }),
    }
}

impl TermBytes {
    /// Frequency-dependent receptor grids plus bounded resampling scratch.
    pub(crate) fn frequency(
        per_window: &[usize],
        channels: &[usize],
        antennas: usize,
        max_cell_values: usize,
    ) -> Self {
        let chunks = per_window
            .iter()
            .fold(0_u64, |acc, &count| acc.saturating_add(count as u64));
        let values = per_window
            .iter()
            .zip(channels)
            .fold(0_u64, |acc, (&count, &channels)| {
                acc.saturating_add(
                    (count as u64)
                        .saturating_mul(channels as u64)
                        .saturating_mul(antennas as u64),
                )
            });
        Self {
            kept: solutions_bytes(per_window)
                .saturating_add(values.saturating_mul(VALUE_BYTES))
                .saturating_add(
                    chunks
                        .saturating_add(1)
                        .saturating_mul(size_of::<usize>() as u64),
                ),
            forming: if chunks == 0 {
                0
            } else {
                (max_cell_values as u64).saturating_mul(64).saturating_add(
                    (channels.iter().copied().max().unwrap_or(0) as u64).saturating_mul(32),
                )
            },
        }
    }
}

#[cfg(test)]
mod audit_tests {
    use super::*;

    #[test]
    fn full_jones_matrix_matches_jp_v_jq_hermitian_for_permuted_correlations() {
        let z = Complex32::new;
        let jp = [z(1.0, 0.2), z(0.1, -0.3), z(-0.2, 0.4), z(0.9, -0.1)];
        let jq = [z(0.8, -0.2), z(-0.15, 0.05), z(0.25, 0.1), z(1.1, 0.3)];
        let v_std = [z(2.0, 0.5), z(0.3, -0.4), z(-0.2, 0.7), z(1.5, -0.1)];
        // Direct J_p V J_q^H reference.
        let l = [
            jp[0] * v_std[0] + jp[1] * v_std[2],
            jp[0] * v_std[1] + jp[1] * v_std[3],
            jp[2] * v_std[0] + jp[3] * v_std[2],
            jp[2] * v_std[1] + jp[3] * v_std[3],
        ];
        let expected_std = [
            l[0] * jq[0].conj() + l[1] * jq[1].conj(),
            l[0] * jq[2].conj() + l[1] * jq[3].conj(),
            l[2] * jq[0].conj() + l[3] * jq[1].conj(),
            l[2] * jq[2].conj() + l[3] * jq[3].conj(),
        ];

        let mut chunks = Chunks::default();
        chunks.push(0, 0.0, 0);
        let term = applied_matrices(JonesKind::General, 2, chunks, vec![jp, jq], vec![0, 2]);
        // Test permuted order [XX, YY, XY, YX] = [[0,0], [1,1], [0,1], [1,0]].
        let permuted = [[0, 0], [1, 1], [0, 1], [1, 0]];
        let mut cell = [v_std[0], v_std[3], v_std[1], v_std[2]];
        term.apply_channels(
            (0, 0.0, 0),
            (0, 1),
            (&permuted, &BatchScales::default()),
            0,
            &mut cell,
        );
        let expected_perm = [
            expected_std[0],
            expected_std[3],
            expected_std[1],
            expected_std[2],
        ];
        for (actual, expected) in cell.iter().zip(expected_perm) {
            assert!((*actual - expected).norm() < 1e-6, "{actual} vs {expected}");
        }

        // Two-correlation diagonal path (circular F): uses p[3*r1] * conj(q[3*r2]).
        let parallel = [[0, 0], [1, 1]];
        let mut cell2 = [v_std[0], v_std[3]];
        term.apply_channels(
            (0, 0.0, 0),
            (0, 1),
            (&parallel, &BatchScales::default()),
            0,
            &mut cell2,
        );
        assert!((cell2[0] - v_std[0] * jp[0] * jq[0].conj()).norm() < 1e-6);
        assert!((cell2[1] - v_std[3] * jp[3] * jq[3].conj()).norm() < 1e-6);

        // Guard empty receptors / zero antennas cleanly without panicking.
        let values = FrequencyValues {
            values: vec![jp, jq],
            offsets: vec![0, 2],
        };
        let mut untouched = [z(1.0, 2.0); 2];
        values.apply_matrix(0, 0, (0, 1), &parallel, 0, &mut untouched);
        values.apply_matrix(2, 0, (0, 1), &[], 0, &mut untouched);
        assert_eq!(untouched, [z(1.0, 2.0); 2]);

        let freq = TermBytes::frequency(&[usize::MAX], &[usize::MAX], usize::MAX, usize::MAX);
        assert_eq!(freq.kept, u64::MAX);
        assert_eq!(freq.forming, u64::MAX);
    }
}
