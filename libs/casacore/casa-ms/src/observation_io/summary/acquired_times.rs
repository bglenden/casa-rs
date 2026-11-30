// SPDX-License-Identifier: LGPL-3.0-or-later
//! Occupied integrations in a held MSv4 base group.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Range, RangeInclusive};

use casa_core::{
    measures::{EpochView, MjdHighPrec},
    memory::btree_node_bytes,
};
use casa_observation::{
    BatchBuffers, Catalogue, ObservationError, PartitionId, ReadEvent, ScanId, TimeRuns,
    VisibilityBatch,
};
use ndarray::{ArrayView1, Axis};

use super::msv4::{ReadKind, grant, request};
use crate::observation_io::{Msv4Observation, Msv4TimeSelection, has_finite_weight};

pub(in crate::observation_io) fn read_acquired_times(
    observation: &Msv4Observation,
    budget: usize,
    selection: Msv4TimeSelection<'_>,
) -> Result<Vec<(usize, f64)>, ObservationError> {
    let plan = plan_times(observation, budget, selection, |count| {
        let window_entries = if matches!(selection, Msv4TimeSelection::Scans { .. }) {
            count.min(observation.catalogue().windows.len())
        } else {
            0
        };
        // Retain pairs and leave room for the sorted public projection.
        count
            .saturating_mul(3 * size_of::<(usize, f64)>())
            .saturating_add(window_entries.saturating_mul(256))
    })?;
    let mut times = Vec::with_capacity(plan.count);
    visit_acquired(
        observation,
        plan,
        selection,
        ReadKind::RowCount,
        |batch, _, time| {
            let window = batch.catalogue.partition(batch.partition).window.0 as usize;
            times.push((window, time));
            Ok(())
        },
    )?;
    Ok(times)
}

pub(in crate::observation_io) fn fields_at_times(
    observation: &Msv4Observation,
    budget: usize,
    range: &RangeInclusive<f64>,
) -> Result<Vec<i32>, ObservationError> {
    let selection = Msv4TimeSelection::InRange(range);
    let plan = plan_times(observation, budget, selection, |count| {
        identifier_projection_bytes(count.min(observation.catalogue().fields.len()))
    })?;
    let mut fields = BTreeSet::new();
    visit_acquired(
        observation,
        plan,
        selection,
        ReadKind::RowCount,
        |batch, index, _| {
            fields.insert(batch.field[index].0 as i32);
            Ok(())
        },
    )?;
    Ok(fields.into_iter().collect())
}

pub(in crate::observation_io) fn field_window_membership(
    observation: &Msv4Observation,
    budget: usize,
    selection: Msv4TimeSelection<'_>,
    field_names: bool,
) -> Result<Vec<(i32, i32)>, ObservationError> {
    let catalogue = observation.catalogue();
    let field_limit = match selection {
        Msv4TimeSelection::Fields(ids) => ids.len().min(catalogue.fields.len()),
        _ => catalogue.fields.len(),
    };
    let window_limit = match selection {
        Msv4TimeSelection::Windows(ids) => ids.len().min(catalogue.windows.len()),
        _ => catalogue.windows.len(),
    };
    let pairs = selected_partitions(observation, selection)
        .fold(0_usize, |count, id| {
            count.saturating_add(catalogue.partition(id).fields.len().min(field_limit))
        })
        .min(field_limit.saturating_mul(window_limit));
    let plan = plan_times(observation, budget, selection, |count| {
        let pairs = pairs.min(count);
        let fields = pairs.min(field_limit);
        btree_node_bytes::<(i32, i32), ()>(pairs)
            .saturating_add(pairs.saturating_mul(size_of::<(i32, i32)>()))
            .saturating_add(identifier_projection_bytes(pairs))
            .saturating_add(fields.saturating_mul(256))
    })?;
    let mut membership = BTreeSet::new();
    visit_acquired(
        observation,
        plan,
        selection,
        ReadKind::RowCount,
        |batch, index, _| {
            let window = catalogue.partition(batch.partition).window.0 as i32;
            membership.insert((batch.field[index].0 as i32, window));
            Ok(())
        },
    )?;
    let membership: Vec<_> = membership.into_iter().collect();
    if field_names {
        let held_pairs = membership
            .capacity()
            .saturating_mul(size_of::<(i32, i32)>());
        check_field_name_projection(catalogue, &membership, budget.saturating_sub(held_pairs))?;
    }
    Ok(membership)
}

fn check_field_name_projection(
    catalogue: &Catalogue,
    membership: &[(i32, i32)],
    budget: usize,
) -> Result<(), ObservationError> {
    let keys = btree_node_bytes::<&str, ()>(membership.len().min(catalogue.fields.len()));
    grant(keys, budget)?;
    let names: BTreeSet<_> = membership
        .iter()
        .map(|&(field, _)| catalogue.fields[field as usize].name.as_str())
        .collect();
    let largest = names
        .iter()
        .map(|name| name.chars().count())
        .max()
        .unwrap_or(0)
        .max(5);
    let owned = names.iter().fold(0_usize, |sum, name| {
        sum.saturating_add(name.len().saturating_mul(5))
    });
    // The Rust and Python names can coexist with a NumPy Unicode array whose
    // element width is the longest returned name.
    let projected = names
        .len()
        .saturating_mul(256_usize.saturating_add(largest.saturating_mul(4)));
    grant(keys.saturating_add(owned).saturating_add(projected), budget)
}

pub(in crate::observation_io) fn scans_at_times(
    observation: &Msv4Observation,
    budget: usize,
    range: &RangeInclusive<f64>,
    session: Option<usize>,
) -> Result<Vec<i32>, ObservationError> {
    let numbers = BTreeSet::new();
    let selection = Msv4TimeSelection::Scans {
        observation: session,
        numbers: &numbers,
    };
    let catalogue = observation.catalogue();
    let entries = selected_partitions(observation, selection).fold(0_usize, |sum, id| {
        sum.saturating_add(catalogue.partition(id).scans.len())
    });
    let plan = plan_times(observation, budget, selection, |count| {
        let entries = entries.min(count);
        btree_node_bytes::<(u32, i32), (f64, f64)>(entries).saturating_add(
            identifier_projection_bytes(entries.min(catalogue.scans.len())),
        )
    })?;
    let mut spans = BTreeMap::<_, (f64, f64)>::new();
    visit_acquired(
        observation,
        plan,
        selection,
        ReadKind::ScanTimes,
        |batch, index, time| {
            let scan = batch.scan.expect("the scan-time query requests scan IDs")[index];
            let number =
                catalogue.scans[scan.0 as usize]
                    .number
                    .ok_or(ObservationError::Unsupported {
                        what: "a nonnumeric scan name",
                    })?;
            let session = catalogue.partition(batch.partition).observation.0;
            let span = spans.entry((session, number)).or_insert((time, time));
            span.0 = span.0.min(time);
            span.1 = span.1.max(time);
            Ok(())
        },
    )?;
    let matching: BTreeSet<_> = spans
        .into_iter()
        .filter(|(_, (start, end))| *end >= *range.start() && *start <= *range.end())
        .map(|((_, scan), _)| scan)
        .collect();
    Ok(matching.into_iter().collect())
}

fn identifier_projection_bytes(entries: usize) -> usize {
    btree_node_bytes::<i32, ()>(entries)
        .saturating_add(entries.saturating_mul(size_of::<i32>() + 2 * size_of::<i64>()))
}

struct AcquisitionPlan {
    count: usize,
    budget: usize,
    fixed: usize,
}

fn plan_times(
    observation: &Msv4Observation,
    budget: usize,
    selection: Msv4TimeSelection<'_>,
    reserve: impl FnOnce(usize) -> usize,
) -> Result<AcquisitionPlan, ObservationError> {
    let selection_bytes = match selection {
        Msv4TimeSelection::All | Msv4TimeSelection::InRange(_) => 0,
        Msv4TimeSelection::Fields(ids) => ids.len().saturating_mul(size_of::<usize>()),
        Msv4TimeSelection::Intent(name) => name.len(),
        Msv4TimeSelection::Windows(ids) => ids.len().saturating_mul(size_of::<usize>() + 256),
        Msv4TimeSelection::Scans { numbers, .. } => btree_node_bytes::<i64, ()>(numbers.len()),
    };
    let budget = budget.saturating_sub(selection_bytes);
    if let Msv4TimeSelection::Scans {
        observation: session,
        ..
    } = selection
    {
        check_scan_identities(observation, session, budget)?;
    }
    let (count, largest) = selected_partitions(observation, selection).try_fold(
        (0_usize, 0_usize),
        |(total, largest), id| {
            let (count, runs) = time_filter(observation, id, selection)?.measure();
            Ok::<_, ObservationError>((total.saturating_add(count), largest.max(runs)))
        },
    )?;
    // One partition's runs, cursor and estimate can overlap the decode buffers.
    let fixed =
        reserve(count).saturating_add(largest.max(4).saturating_mul(6 * size_of::<Range<usize>>()));
    grant(fixed, budget)?;
    Ok(AcquisitionPlan {
        count,
        budget,
        fixed,
    })
}

fn check_scan_identities(
    observation: &Msv4Observation,
    session: Option<usize>,
    budget: usize,
) -> Result<(), ObservationError> {
    let catalogue = observation.catalogue();
    if let Some(session) = session.filter(|id| *id >= catalogue.observations.len()) {
        return Err(ObservationError::InvalidRequest {
            reason: format!(
                "Observation ID {session} out of range, must be less than {}",
                catalogue.observations.len()
            ),
        });
    }
    let all_numbers = BTreeSet::new();
    let all_scans = Msv4TimeSelection::Scans {
        observation: session,
        numbers: &all_numbers,
    };
    let mut identities = BTreeMap::new();
    for id in selected_partitions(observation, all_scans) {
        let part = catalogue.partition(id);
        if part.scans.is_empty() {
            return Err(ObservationError::Unsupported {
                what: "a partition without scan_name for scan queries",
            });
        }
        for &scan in &part.scans {
            let number =
                catalogue.scans[scan.0 as usize]
                    .number
                    .ok_or(ObservationError::Unsupported {
                        what: "a nonnumeric scan name",
                    })?;
            let key = (part.observation.0, number);
            if let Some(&known) = identities.get(&key) {
                if known != scan {
                    return Err(ObservationError::Unsupported {
                        what: "distinct names for the same scan number in one observation",
                    });
                }
            } else {
                grant(
                    btree_node_bytes::<(u32, i32), ScanId>(identities.len() + 1),
                    budget,
                )?;
                identities.insert(key, scan);
            }
        }
    }
    Ok(())
}

fn visit_acquired(
    observation: &Msv4Observation,
    plan: AcquisitionPlan,
    selection: Msv4TimeSelection<'_>,
    kind: ReadKind,
    mut visit: impl FnMut(&VisibilityBatch<'_>, usize, f64) -> Result<(), ObservationError>,
) -> Result<(), ObservationError> {
    let origin = MjdHighPrec::new(0.0, 0.0);
    for id in selected_partitions(observation, selection) {
        let selected = time_filter(observation, id, selection)?.into_runs();
        if selected.as_ref().is_some_and(TimeRuns::is_empty) {
            continue;
        }
        let request = request(observation, id, plan.fixed, plan.budget, kind)?;
        let mut traversal = observation.bind_held_summary(&request, selected)?;
        let mut buffers = BatchBuffers::with_envelope(traversal.estimate.peak_buffer_bytes());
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
                    visit(&batch, index, time)?;
                }
            }
        }
    }
    Ok(())
}

fn selected_partitions<'a>(
    observation: &'a Msv4Observation,
    selection: Msv4TimeSelection<'a>,
) -> impl Iterator<Item = PartitionId> + 'a {
    (0..observation.catalogue().partitions.len())
        .map(|index| PartitionId(index as u32))
        .filter(move |&id| includes_partition(observation, id, selection))
}

fn includes_partition(
    observation: &Msv4Observation,
    id: PartitionId,
    selection: Msv4TimeSelection<'_>,
) -> bool {
    if !observation.partition_has_samples(id.0 as usize) {
        return false;
    }
    let catalogue = observation.catalogue();
    let part = catalogue.partition(id);
    match selection {
        Msv4TimeSelection::Fields(fields) => part
            .fields
            .iter()
            .any(|id| fields.binary_search(&(id.0 as usize)).is_ok()),
        Msv4TimeSelection::All | Msv4TimeSelection::InRange(_) => true,
        Msv4TimeSelection::Intent(name) => part.intents.iter().any(|intent| intent == name),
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

struct TimeFilter<F> {
    range: Range<usize>,
    predicate: Option<F>,
}

impl<F: Fn(usize) -> bool> TimeFilter<F> {
    fn measure(&self) -> (usize, usize) {
        self.predicate.as_ref().map_or_else(
            || (self.range.len(), 1),
            |accept| measure_runs(self.range.clone(), accept),
        )
    }

    fn into_runs(self) -> Option<TimeRuns> {
        self.predicate
            .map(|accept| TimeRuns::matching(self.range, accept))
    }
}

fn time_filter<'a>(
    observation: &'a Msv4Observation,
    id: PartitionId,
    selection: Msv4TimeSelection<'a>,
) -> Result<TimeFilter<impl Fn(usize) -> bool + 'a>, ObservationError> {
    let catalogue = observation.catalogue();
    let (fields, scans) =
        observation
            .base_fields_and_scans(id)
            .ok_or(ObservationError::Unsupported {
                what: "an MSv4 acquisition query without a base data group",
            })?;
    let (field, numbered, in_range) = match selection {
        Msv4TimeSelection::Fields(fields) => (Some(fields), None, None),
        Msv4TimeSelection::Scans { numbers, .. } if !numbers.is_empty() => {
            let scans = scans.ok_or(ObservationError::Unsupported {
                what: "an MSv4 acquisition query without scan_name",
            })?;
            (None, Some((scans, numbers)), None)
        }
        Msv4TimeSelection::InRange(range) => {
            let partition = catalogue.partition(id);
            let times = EpochView::new(
                partition.time_scale,
                partition.time_origin,
                ArrayView1::from(observation.time_offsets_s(id)?),
            );
            (None, None, Some((range, times)))
        }
        _ => (None, None, None),
    };
    let origin = MjdHighPrec::new(0.0, 0.0);
    Ok(TimeFilter {
        range: 0..fields.len(),
        predicate: (field.is_some() || numbered.is_some() || in_range.is_some()).then_some(
            move |time: usize| {
                field.is_none_or(|ids| ids.binary_search(&(fields[time].0 as usize)).is_ok())
                    && numbered.is_none_or(|(scans, numbers)| {
                        catalogue.scans[scans[time].0 as usize]
                            .number
                            .is_some_and(|n| numbers.contains(&i64::from(n)))
                    })
                    && in_range.as_ref().is_none_or(|(range, times)| {
                        range.contains(&times.seconds_since(time, origin))
                    })
            },
        ),
    })
}

fn measure_runs(range: Range<usize>, accept: impl Fn(usize) -> bool) -> (usize, usize) {
    let (mut count, mut runs, mut last) = (0, 0, None);
    for time in range.filter(|&time| accept(time)) {
        count += 1;
        runs += usize::from(last.is_none_or(|previous| previous + 1 != time));
        last = Some(time);
    }
    (count, runs)
}

#[cfg(test)]
mod tests {
    use super::measure_runs;

    #[test]
    fn sparse_time_plan_counts_only_the_selected_times_and_runs() {
        assert_eq!(
            measure_runs(0..1_000_000, |t| matches!(t, 0 | 1 | 40_001)),
            (3, 2)
        );
        assert_eq!(measure_runs(1..40, |_| false), (0, 0));
    }
}
