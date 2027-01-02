// SPDX-License-Identifier: LGPL-3.0-or-later
//! Phase-lifetime memory accounting and traversal sizing for MSv4 `concat`.

use std::collections::BTreeMap;
use std::path::Path;

use casa_ms::observation_io::creation::{Ledger, catalogue_bytes, grid_bytes, lockstep};
use casa_ms::observation_io::{Msv4Codec, Msv4Writer};
use casa_observation::{
    AntennaId, Catalogue, DataGroupEntry, InputMap, ObservationError, PartitionEntry, PartitionId,
    ScanEntry, ScanId,
};

use super::{IncomingSession, OpenedInput, OutputPlan, PartitionSpec, ScanSession};

/// Bytes estimated per created Zarr payload array metadata document (`zarr.json`).
const PAYLOAD_ARRAY_DOC_BYTES: usize = 1500;
/// Fixed allowance for JSON and coordinate encoding scratch during dataset declaration.
const DECLARATION_OVERHEAD_BYTES: usize = 16 << 10;

pub(super) fn strings_bytes(values: &Vec<String>) -> usize {
    values.capacity() * size_of::<String>() + values.iter().map(String::capacity).sum::<usize>()
}

pub(super) fn scan_offsets_bound(opened: &[OpenedInput]) -> usize {
    let obs_count: usize = opened
        .iter()
        .map(|input| input.catalogue.observations.len())
        .sum();
    let per_obs = size_of::<ScanSession>()
        + size_of::<i32>()
        + size_of::<Option<[i32; 2]>>()
        + size_of::<IncomingSession>()
        + 2 * size_of::<(i32, i32)>();
    obs_count
        .saturating_mul(per_obs)
        .saturating_add(opened.len().saturating_mul(size_of::<Vec<i32>>()))
}

pub(super) fn output_extra_bound(opened: &[OpenedInput]) -> usize {
    let cat_sum: usize = opened
        .iter()
        .map(|input| catalogue_bytes(&input.catalogue))
        .sum();
    let parts: usize = opened
        .iter()
        .map(|input| input.catalogue.partitions.len())
        .sum();
    let scans: usize = opened
        .iter()
        .flat_map(|input| &input.catalogue.partitions)
        .map(|partition| partition.scans.len())
        .sum();
    cat_sum
        .saturating_add(parts.saturating_mul(
            size_of::<PartitionSpec>() + 128 + 2 * (size_of::<DataGroupEntry>() + 96),
        ))
        .saturating_add(scans.saturating_mul(size_of::<ScanEntry>() + 128))
        .saturating_add(4096)
}

fn input_map_bytes(map: &InputMap) -> usize {
    let InputMap {
        antennas,
        windows,
        fields,
        sources,
        states,
        processors,
        observations,
        counterparts,
    } = map;
    antennas.capacity() * size_of::<casa_observation::AntennaId>()
        + windows.capacity() * size_of::<casa_observation::WindowId>()
        + fields.capacity() * size_of::<casa_observation::FieldId>()
        + sources.capacity() * size_of::<Option<casa_observation::SourceId>>()
        + states.capacity() * size_of::<casa_observation::StateId>()
        + processors.capacity() * size_of::<casa_observation::ProcessorId>()
        + observations.capacity() * size_of::<casa_observation::ObservationId>()
        + counterparts.capacity() * size_of::<bool>()
}

pub(super) fn output_plan_bytes(plan: &OutputPlan) -> usize {
    catalogue_bytes(&plan.catalogue)
        .saturating_add(strings_bytes(&plan.groups))
        .saturating_add(plan.partitions.capacity() * size_of::<PartitionSpec>())
        .saturating_add(
            plan.partitions
                .iter()
                .map(|spec| spec.dataset_name.capacity())
                .sum::<usize>(),
        )
        .saturating_add(plan.merged_inputs.capacity() * size_of::<InputMap>())
        .saturating_add(
            plan.merged_inputs
                .iter()
                .map(input_map_bytes)
                .sum::<usize>(),
        )
        .saturating_add(strings_bytes(&plan.losses))
}

pub(super) fn retained_pointing_plan_bytes(partitions: usize, antennas: usize) -> usize {
    partitions.saturating_mul(
        size_of::<casa_observation::PointingRequest>()
            + antennas.saturating_mul(size_of::<AntennaId>()),
    )
}

pub(super) fn scan_lookup_bytes(lookup: &BTreeMap<(i32, Vec<String>), ScanId>) -> usize {
    lookup
        .len()
        .saturating_mul(size_of::<((i32, Vec<String>), ScanId)>() * 2)
        .saturating_add(
            lookup
                .keys()
                .map(|(_, intents)| strings_bytes(intents))
                .sum::<usize>(),
        )
}

pub(super) fn registry_window_bytes(entry: &PartitionEntry) -> usize {
    entry
        .spectral_window
        .capacity()
        .saturating_add(entry.frequencies_hz.len().saturating_mul(size_of::<f64>()))
        .saturating_add(512)
}

pub(super) fn writer_retained_bytes(times: usize, baselines: usize, groups: usize) -> usize {
    Msv4Writer::retained_bytes(
        times,
        baselines,
        groups,
        (5usize.saturating_add(groups)).saturating_mul(PAYLOAD_ARRAY_DOC_BYTES),
    )
}

pub(super) fn declaration_transient_bytes(
    out_cat: &Catalogue,
    out_pid: PartitionId,
    extents: &[usize; 4],
) -> usize {
    let [times, baselines, channels, corrs] = *extents;
    let numeric = times
        .max(baselines)
        .max(channels)
        .saturating_mul(size_of::<f64>() * 2);
    let max_field = out_cat
        .fields
        .iter()
        .map(|f| f.name.len())
        .max()
        .unwrap_or(1);
    let max_scan = out_cat
        .scans
        .iter()
        .map(|s| s.name.len())
        .max()
        .unwrap_or(1);
    let max_ant = out_cat
        .antennas
        .iter()
        .map(|a| a.name.len())
        .max()
        .unwrap_or(1);
    let max_pol = out_cat
        .partition(out_pid)
        .correlations
        .iter()
        .map(|c| c.label().len())
        .max()
        .unwrap_or(1);
    let coord_work = [
        Msv4Writer::string_coordinate_work_bytes(times, max_field, max_field),
        Msv4Writer::string_coordinate_work_bytes(times, max_scan, max_scan),
        Msv4Writer::string_coordinate_work_bytes(baselines, max_ant, max_ant),
        Msv4Writer::string_coordinate_work_bytes(corrs, max_pol, max_pol),
    ]
    .into_iter()
    .max()
    .unwrap_or(0);
    let coord_work = usize::try_from(coord_work).unwrap_or(usize::MAX);
    let mut fields_work = out_cat.partition(out_pid).fields.len().saturating_mul(64);
    for field_id in &out_cat.partition(out_pid).fields {
        if let Some(ephem) = out_cat
            .fields
            .get(field_id.0 as usize)
            .and_then(|field| field.ephemeris.as_ref())
        {
            let samples = ephem.times_mjd().len();
            fields_work = fields_work.max(
                samples
                    .saturating_mul(6 * size_of::<f64>())
                    .saturating_add(times.saturating_mul(4 * size_of::<f64>())),
            );
        }
    }
    let antennas_work = out_cat
        .antennas
        .len()
        .saturating_mul(128 + 3 * size_of::<f64>());
    grid_bytes(times, baselines)
        .saturating_add(numeric.max(coord_work).max(fields_work).max(antennas_work))
        .saturating_add(DECLARATION_OVERHEAD_BYTES)
}

pub(super) struct ChosenBatch {
    pub(super) times: usize,
    pub(super) in_per_time: usize,
    pub(super) working_set: usize,
}

fn out_batch_per_time(
    baselines: usize,
    channels: usize,
    corrs: usize,
    out_groups: usize,
    weights_per_channel: bool,
) -> usize {
    let cube = baselines.saturating_mul(channels).saturating_mul(corrs);
    let weights = if weights_per_channel {
        cube.saturating_mul(size_of::<f32>())
    } else {
        baselines
            .saturating_mul(corrs)
            .saturating_mul(size_of::<f32>())
    };
    let primary = cube
        .saturating_mul(size_of::<num_complex::Complex32>() + size_of::<bool>())
        .saturating_add(weights)
        .saturating_add(baselines.saturating_mul(5 * size_of::<f64>()))
        .saturating_add(size_of::<f64>() + 2 * size_of::<u32>());
    let extra_group = cube
        .saturating_mul(size_of::<num_complex::Complex32>())
        .saturating_add(size_of::<f64>() + size_of::<u32>());
    primary.saturating_add(out_groups.saturating_sub(1).saturating_mul(extra_group))
}

fn writer_scratch_per_time(
    baselines: usize,
    channels: usize,
    corrs: usize,
    weights_per_channel: bool,
) -> usize {
    let timing = baselines.saturating_mul(2 * size_of::<f64>());
    if weights_per_channel {
        timing
    } else {
        // Non-standard-layout broadcast weights are expanded into scratch.
        timing.saturating_add(
            baselines
                .saturating_mul(channels)
                .saturating_mul(corrs)
                .saturating_mul(size_of::<f32>()),
        )
    }
}

pub(super) fn working_set_bytes(
    batch_times: usize,
    sizing: &lockstep::Sizing,
    is_msv4: bool,
    out_extents: [usize; 4],
    out_chunks: [u64; 4],
    out_groups: usize,
) -> usize {
    let [total_times, baselines, channels, corrs] = out_extents;
    let ct = usize::try_from(out_chunks[0])
        .unwrap_or(usize::MAX)
        .max(1)
        .min(total_times.max(1));
    let aligned_whole =
        batch_times >= ct && (batch_times.is_multiple_of(ct) || batch_times == total_times);
    let held = if aligned_whole {
        0
    } else {
        ct.saturating_mul(Msv4Writer::payload_per_time_bytes(
            baselines, channels, corrs, out_groups,
        ))
    };
    let persistent_staging = if is_msv4 { 0 } else { sizing.staging() };
    let in_bytes = batch_times
        .saturating_mul(sizing.integration())
        .saturating_add(sizing.chunk_row_cache())
        .saturating_add(persistent_staging);
    // MSv4 sequential cursors drop their per-group decode scratch before the
    // callback runs, so decode staging and remapped/encode buffers are disjoint.
    let decode_peak = in_bytes.saturating_add(if is_msv4 { sizing.max_staging() } else { 0 });
    let per_channel = sizing.weights_per_channel();
    let out_per_time =
        out_batch_per_time(baselines, channels, corrs, out_groups, per_channel).saturating_add(
            writer_scratch_per_time(baselines, channels, corrs, per_channel),
        );
    let encode_ws = Msv4Writer::write_workspace_bytes(
        out_chunks,
        out_extents,
        Msv4Codec::BloscLz4,
        batch_times,
    );
    let callback_peak = in_bytes
        .saturating_add(batch_times.saturating_mul(out_per_time))
        .saturating_add(encode_ws);
    held.saturating_add(decode_peak.max(callback_peak))
}

pub(super) struct BatchShape {
    pub(super) is_msv4: bool,
    pub(super) out_extents: [usize; 4],
    pub(super) out_chunks: [u64; 4],
    pub(super) out_groups: usize,
}

/// Pick the largest traversal batch size (preferring whole output time chunks
/// so nothing is held) whose complete working set fits in `available` bytes.
/// Falls back to smaller partial batches down to 1 time before refusing.
pub(super) fn choose_batch_times(
    sizing: &lockstep::Sizing,
    shape: BatchShape,
    fixed_held: usize,
    budget: usize,
) -> Result<ChosenBatch, ObservationError> {
    let available = budget.saturating_sub(fixed_held);
    let total_times = shape.out_extents[0];
    let ct = usize::try_from(shape.out_chunks[0])
        .unwrap_or(usize::MAX)
        .max(1)
        .min(total_times.max(1));
    let in_per_time = sizing.integration();
    let target_batch_bytes = (16 << 20).min(budget / 8).max(1 << 20);
    let ws = |t: usize| {
        working_set_bytes(
            t,
            sizing,
            shape.is_msv4,
            shape.out_extents,
            shape.out_chunks,
            shape.out_groups,
        )
    };

    if total_times <= ct {
        let full = ws(total_times);
        if full <= available {
            return Ok(ChosenBatch {
                times: total_times,
                in_per_time,
                working_set: full,
            });
        }
    } else {
        let max_k = (total_times / ct)
            .min((target_batch_bytes / ct.saturating_mul(in_per_time).max(1)).max(1));
        for k in (1..=max_k).rev() {
            let t = k * ct;
            let bytes = ws(t);
            if bytes <= available {
                return Ok(ChosenBatch {
                    times: t,
                    in_per_time,
                    working_set: bytes,
                });
            }
        }
    }

    if ct > 1 {
        let max_partial = (ct - 1).min((target_batch_bytes / in_per_time.max(1)).max(1));
        for t in (1..=max_partial).rev() {
            let bytes = ws(t);
            if bytes <= available {
                return Ok(ChosenBatch {
                    times: t,
                    in_per_time,
                    working_set: bytes,
                });
            }
        }
    }

    let least = ws(1).min(ws(ct));
    Err(ObservationError::OverBudget {
        what: "MSv4 concat working set",
        required: fixed_held.saturating_add(least),
        budget,
    })
}

pub(super) fn admit_grant_increase(
    ledger: &mut Ledger,
    what: &'static str,
    granted: &mut usize,
    total: usize,
) -> Result<(), ObservationError> {
    if total > *granted {
        ledger.admit(what, total - *granted)?;
        *granted = total;
    }
    Ok(())
}

pub(super) fn path_label_bytes(path: &Path) -> usize {
    path.as_os_str().len()
}
