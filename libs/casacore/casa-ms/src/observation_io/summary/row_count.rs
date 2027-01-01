// SPDX-License-Identifier: LGPL-3.0-or-later
//! Count acquired rows and unflagged row equivalents through a held MSv4 reader.

use casa_observation::{BatchBuffers, ObservationError, PartitionId, ReadEvent, VisibilityBatch};

use super::msv4::{ReadKind, request};
use crate::observation_io::{Msv4Observation, has_finite_weight};

pub(in crate::observation_io) fn count_acquired_rows(
    observation: &Msv4Observation,
    budget: usize,
    include_autocorrelations: bool,
    include_flagged: bool,
) -> Result<f64, ObservationError> {
    let kind = if include_flagged {
        ReadKind::RowCount
    } else {
        ReadKind::UnflaggedRows
    };
    let mut total = 0.0;
    for (index, partition) in observation.catalogue().partitions.iter().enumerate() {
        if !observation.partition_has_samples(index) {
            continue;
        }
        // A total-power partition cannot contribute a cross-correlation.
        // Leave missing base groups to the usual request validation.
        if !include_autocorrelations
            && partition.baselines.iter().all(|pair| pair.is_auto())
            && partition.data_group("base").is_some()
        {
            continue;
        }
        // The caller has already charged the held observation.
        let request = request(observation, PartitionId(index as u32), 0, budget, kind)?;
        if include_flagged {
            let mut rows = 0_u128;
            let mut traversal = observation.bind_held_summary(&request, None)?;
            let mut buffers = BatchBuffers::with_envelope(traversal.estimate.peak_buffer_bytes());
            while let Some(event) = traversal.next(&mut buffers)? {
                if let ReadEvent::Batch(batch) = event {
                    rows += count_batch_units(&batch, None, include_autocorrelations)?;
                }
            }
            total += rows as f64;
        } else {
            let cells = partition
                .frequencies_hz
                .len()
                .checked_mul(partition.correlations.len())
                .filter(|&cells| cells > 0)
                .ok_or_else(|| ObservationError::InvalidStore {
                    reason: "the stored FLAG and WEIGHT axes disagree in the row count".into(),
                })?;
            let mut unflagged_cells = 0_u128;
            observation.visit_stored_flag_batches(&request, None, |batch, flags| {
                unflagged_cells += count_batch_units(batch, Some(flags), include_autocorrelations)?;
                Ok(true)
            })?;
            // XRADIO stores one channel width per window, so each cell
            // contributes the same fraction of a physical row's bandwidth.
            total += unflagged_cells as f64 / cells as f64;
        }
    }
    Ok(total)
}

fn count_batch_units(
    batch: &VisibilityBatch<'_>,
    stored_flags: Option<&[u8]>,
    include_autocorrelations: bool,
) -> Result<u128, ObservationError> {
    let per_time = batch.samples_per_time();
    if per_time == 0 {
        return Ok(0);
    }
    let weights = batch.group.weights.expect("row counts request weights");
    let cells = batch
        .channel_count()
        .checked_mul(batch.correlations.len())
        .filter(|&cells| cells > 0)
        .ok_or_else(|| ObservationError::InvalidStore {
            reason: "the stored FLAG and WEIGHT axes disagree in the row count".into(),
        })?;
    if stored_flags.is_some_and(|flags| flags.len() != weights.len()) {
        return Err(ObservationError::InvalidStore {
            reason: "the stored FLAG and WEIGHT axes disagree in the row count".into(),
        });
    }
    let mut units = 0_u128;
    for (sample, weight) in weights.outer_iter().enumerate() {
        if (!include_autocorrelations && batch.baselines[sample % per_time].is_auto())
            || !has_finite_weight(&weight)
        {
            continue;
        }
        units += stored_flags.map_or(1, |flags| {
            let start = sample * cells;
            flags[start..start + cells]
                .iter()
                .filter(|&&flag| flag == 0)
                .count() as u128
        });
    }
    Ok(units)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;

    #[test]
    fn count_batch_units_accumulates_exact_unflagged_cells_for_non_power_of_two_axes() {
        let root = tempfile::tempdir().expect("scratch");
        let archive = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(GzDecoder::new(archive.as_slice()))
            .unpack(root.path())
            .expect("trial archive");
        let trial = Msv4Observation::open(root.path().join("ms_trial.ps.zarr")).expect("trial");
        let mut req = request(
            &trial,
            PartitionId(0),
            0,
            usize::MAX,
            ReadKind::UnflaggedRows,
        )
        .expect("req");
        req.channels = 0..3;
        let mut trav = trial.bind_read(&req).expect("trav");
        let mut bufs = BatchBuffers::default();
        let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs).expect("batch") else {
            panic!("expected batch");
        };
        let cells = batch.channel_count() * batch.correlations.len();
        assert_eq!(cells, 12);
        // Mark exactly 4 of 12 cells (1/3) unflagged in every sample (120 samples).
        let mut flags = vec![1_u8; batch.samples() * cells];
        for sample in 0..batch.samples() {
            flags[sample * cells..sample * cells + 4].fill(0);
        }
        let units = count_batch_units(&batch, Some(&flags), true).expect("count units");
        assert_eq!(units, 480);
        // Integer accumulation followed by one division gives exact 40.0.
        assert_eq!(units as f64 / cells as f64, 40.0);
        assert_eq!(
            count_batch_units(&batch, None, true).expect("row count"),
            120
        );
    }
}
