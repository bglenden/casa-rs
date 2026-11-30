// SPDX-License-Identifier: LGPL-3.0-or-later
//! Occupied integrations in a held MSv4 base group.

use std::fs::File;
use std::ops::Range;
use std::path::Path;

use casa_core::{measures::MjdHighPrec, memory::btree_node_bytes};
use casa_observation::{
    BatchBuffers, Catalogue, ObservationError, PartitionId, ReadEvent, TimeRuns,
};
use ndarray::Axis;

use super::msv4::{ReadKind, grant, request};
use crate::observation_io::{Msv4Observation, Msv4TimeSelection, has_finite_weight};

pub(in crate::observation_io) fn read_acquired_times(
    path: &Path,
    directory: &File,
    budget: usize,
    selection: Msv4TimeSelection<'_>,
) -> Result<Vec<(usize, f64)>, ObservationError> {
    let selection_bytes = match selection {
        Msv4TimeSelection::Field(_) => 0,
        Msv4TimeSelection::Windows(ids) => ids.len().saturating_mul(size_of::<usize>() + 256),
        Msv4TimeSelection::Scans { numbers, .. } => btree_node_bytes::<i64, ()>(numbers.len()),
    };
    let budget = budget.saturating_sub(selection_bytes);
    // Use the attachment's catalogue profile so its field and session IDs
    // still refer to the same records. Read payload only from the base group.
    let observation =
        Msv4Observation::open_catalogue(path, directory, &mut |required| grant(required, budget))?;
    let catalogue = observation.catalogue();
    let partitions = (0..catalogue.partitions.len())
        .map(|index| PartitionId(index as u32))
        .filter(|&id| includes_partition(catalogue, id, selection));
    let (count, largest) =
        partitions
            .clone()
            .try_fold((0_usize, 0_usize), |(total, largest), id| {
                let count = observation.time_offsets_s(id)?.len();
                Ok::<_, ObservationError>((total.saturating_add(count), largest.max(count)))
            })?;
    // Retain the result and leave room for its sorted, deduplicated public
    // projection. One selected partition's run list and its cursor/estimate
    // copies can also overlap the decode buffers.
    let window_entries = if matches!(selection, Msv4TimeSelection::Scans { .. }) {
        count.min(catalogue.windows.len())
    } else {
        0
    };
    let fixed = observation
        .held_bytes()
        .saturating_add(count.saturating_mul(3 * size_of::<(usize, f64)>()))
        .saturating_add(window_entries.saturating_mul(256))
        .saturating_add(largest.saturating_mul(6 * size_of::<Range<usize>>()));
    grant(fixed, budget)?;
    let mut times = Vec::with_capacity(count);
    for id in partitions {
        let selected = selected_times(&observation, id, selection)?;
        if selected.as_ref().is_some_and(TimeRuns::is_empty) {
            continue;
        }
        let window = catalogue.partition(id).window.0 as usize;
        let request = request(&observation, id, fixed, budget, ReadKind::RowCount)?;
        let mut traversal = observation.bind_held_summary(&request, selected)?;
        let mut buffers = BatchBuffers::with_envelope(traversal.estimate.peak_buffer_bytes());
        let origin = MjdHighPrec::new(0.0, 0.0);
        while let Some(event) = traversal.next(&mut buffers)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            let weights = batch
                .group
                .weights
                .expect("the acquisition query requests weights");
            let groups = weights.axis_chunks_iter(Axis(0), batch.samples_per_time());
            for (index, weights) in groups.enumerate() {
                if weights.outer_iter().any(|row| has_finite_weight(&row)) {
                    let time = batch.time.seconds_since(index, origin);
                    if !time.is_finite() {
                        return Err(ObservationError::InvalidStore {
                            reason: "a nonfinite time for an acquired MSv4 integration".into(),
                        });
                    }
                    times.push((window, time));
                }
            }
        }
    }
    Ok(times)
}

fn includes_partition(
    catalogue: &Catalogue,
    id: PartitionId,
    selection: Msv4TimeSelection<'_>,
) -> bool {
    let part = catalogue.partition(id);
    if part.baselines.is_empty() || part.frequencies_hz.is_empty() || part.correlations.is_empty() {
        return false;
    }
    match selection {
        Msv4TimeSelection::Field(field) => part.fields.iter().any(|id| id.0 as usize == field),
        Msv4TimeSelection::Windows(windows) => {
            windows.binary_search(&(part.window.0 as usize)).is_ok()
        }
        Msv4TimeSelection::Scans {
            observation,
            numbers,
        } => {
            observation.is_none_or(|id| id == part.observation.0 as usize)
                && (numbers.is_empty()
                    || part.scans.iter().any(|scan| {
                        catalogue.scans[scan.0 as usize]
                            .number
                            .is_some_and(|n| numbers.contains(&i64::from(n)))
                    }))
        }
    }
}

fn selected_times(
    observation: &Msv4Observation,
    id: PartitionId,
    selection: Msv4TimeSelection<'_>,
) -> Result<Option<TimeRuns>, ObservationError> {
    let catalogue = observation.catalogue();
    let (fields, scans) =
        observation
            .base_fields_and_scans(id)
            .ok_or(ObservationError::Unsupported {
                what: "an MSv4 acquisition query without a base data group",
            })?;
    let runs = match selection {
        Msv4TimeSelection::Field(field) => {
            TimeRuns::matching(0..fields.len(), |time| fields[time].0 as usize == field)
        }
        Msv4TimeSelection::Scans { numbers, .. } if !numbers.is_empty() => {
            let scans = scans.ok_or(ObservationError::Unsupported {
                what: "an MSv4 acquisition query without scan_name",
            })?;
            TimeRuns::matching(0..scans.len(), |time| {
                catalogue.scans[scans[time].0 as usize]
                    .number
                    .is_some_and(|n| numbers.contains(&i64::from(n)))
            })
        }
        _ => return Ok(None),
    };
    Ok(Some(runs))
}
