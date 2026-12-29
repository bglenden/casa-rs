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
            let mut traversal = observation.bind_held_summary(&request, None)?;
            let mut buffers = BatchBuffers::with_envelope(traversal.estimate.peak_buffer_bytes());
            while let Some(event) = traversal.next(&mut buffers)? {
                if let ReadEvent::Batch(batch) = event {
                    total += count_batch(&batch, None, include_autocorrelations)?;
                }
            }
        } else {
            observation.visit_stored_flag_batches(&request, None, |batch, flags| {
                total += count_batch(batch, Some(flags), include_autocorrelations)?;
                Ok(true)
            })?;
        }
    }
    Ok(total)
}

fn count_batch(
    batch: &VisibilityBatch<'_>,
    stored_flags: Option<&[u8]>,
    include_autocorrelations: bool,
) -> Result<f64, ObservationError> {
    let weights = batch.group.weights.expect("row counts request weights");
    let cells = batch.channel_count() * batch.correlations.len();
    if cells == 0 || stored_flags.is_some_and(|flags| flags.len() != weights.len()) {
        return Err(ObservationError::InvalidStore {
            reason: "the stored FLAG and WEIGHT axes disagree in the row count".into(),
        });
    }
    let mut count = 0.0;
    for (sample, weight) in weights.outer_iter().enumerate() {
        if (!include_autocorrelations
            && batch.baselines[sample % batch.samples_per_time()].is_auto())
            || !has_finite_weight(&weight)
        {
            continue;
        }
        count += stored_flags.map_or(1.0, |flags| {
            let start = sample * cells;
            let unflagged = flags[start..start + cells]
                .iter()
                .filter(|&&flag| flag == 0)
                .count();
            // XRADIO stores one channel width per window, so each cell
            // contributes the same fraction of a physical row's bandwidth.
            unflagged as f64 / cells as f64
        });
    }
    Ok(count)
}
