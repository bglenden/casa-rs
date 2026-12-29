// SPDX-License-Identifier: LGPL-3.0-or-later
//! Concatenating MSv2 and MSv4 observations directly into an MSv4 processing
//! set through `Msv4ProcessingSetWriter`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::quanta::time::utc_now_iso8601;
use casa_ms::initial_model_visibility;
use casa_ms::observation_io::creation::{
    CreationInput, Loss, Replacement, lockstep, losses, name_msv4_entities, pointing_plan,
};
use casa_ms::observation_io::{
    Msv2Observation, Msv4Codec, Msv4Observation, Msv4ProcessingSetWriter, Msv4StorageOptions,
    OpenOptions, is_msv4_store,
};
use casa_observation::{
    AntennaId, AntennaPointing, BatchBuffers, BatchHeader, Catalogue, CorrelationAxis, FieldId,
    MergeTolerance, Observation, ObservationError, ObservationId, PartitionEntry, PartitionId,
    Roles, ScanEntry, ScanId, Shared, Sharing, TimeBaselineGrid, VisibilityBatch, VisibilityUnits,
    WeightRule, merge,
};
use ndarray::ArrayView3;
use num_complex::Complex32;

use super::{ConcatReport, ConcatRequest, check_concat_losses, invalid};
use crate::convert::resolved_xradio_chunks;

struct OpenedInput {
    path: PathBuf,
    weight_scale: f32,
    observation: Box<dyn Observation>,
    catalogue: Catalogue,
    appearance: Vec<ObservationId>,
}

struct OutputPlan {
    groups: Vec<String>,
    partitions: Vec<PartitionSpec>,
    catalogue: Catalogue,
    merged_inputs: Vec<casa_observation::InputMap>,
    losses: Vec<String>,
}

struct PartitionSpec {
    input_index: usize,
    input_partition: PartitionId,
    out_partition: PartitionId,
    dataset_name: String,
    scan_offset: i32,
}

#[derive(Clone, Copy)]
struct ScanSession {
    id: i32,
    scans: [i32; 2],
}

#[derive(Clone, Copy)]
struct IncomingSession {
    own: i32,
    written: i32,
    counterpart: bool,
}

pub(super) fn write_msv4(
    request: &ConcatRequest,
    inputs: Vec<CreationInput>,
    tolerance: MergeTolerance,
    memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    let batch_bytes = (16 << 20).min(memory_bytes / 8).max(1 << 20);
    let replacing = request
        .concatvis
        .exists()
        .then(|| Replacement::hold(&request.concatvis))
        .transpose()?;
    let target = if replacing.is_some() {
        unused_sibling(&request.concatvis)?
    } else {
        request.concatvis.clone()
    };

    let opened = open_inputs(&inputs)?;
    let plan = build_output_plan(&opened, &request.concatvis, tolerance)?;
    let out_catalogue = Arc::new(plan.catalogue);
    let mut pointings = Vec::with_capacity(opened.len());
    let mut losses = plan.losses;
    for input in &opened {
        let inv = losses::inventory(
            &input.path,
            &input.catalogue,
            &plan.groups,
            losses::Store::Msv4,
        )?;
        let is_msv4 = is_msv4_store(&input.path);
        check_concat_losses(&inv, is_msv4, true, request.copypointing)?;
        losses.extend(inv.into_iter().map(|loss| loss.to_string()));
        if request.copypointing {
            let (pointing, lost) = pointing_plan::plan(
                &input.path,
                input.observation.as_ref(),
                losses::Store::Msv4,
                batch_bytes,
            )?;
            losses.extend(lost.into_iter().map(|loss| loss.to_string()));
            pointings.push(Some(pointing));
        } else {
            let (_, lost) = pointing_plan::omitted(&input.path)?;
            losses.extend(lost.into_iter().map(|loss| loss.to_string()));
            pointings.push(None);
        }
    }

    let creator = format!("casa-rs concat {}", env!("CARGO_PKG_VERSION"));
    let creation_date = utc_now_iso8601();
    let set = Msv4ProcessingSetWriter::create(&target)?;
    let mut total_batches = 0usize;
    let mut total_samples = 0usize;
    let mut total_rows = 0usize;

    let write_result = (|| -> Result<(), ObservationError> {
        for spec in &plan.partitions {
            let src = &opened[spec.input_index];
            let obs = src.observation.as_ref();
            let merged_map = &plan.merged_inputs[spec.input_index];
            let in_cat = &src.catalogue;
            let in_entry = in_cat.partition(spec.input_partition);
            let first_group = &in_entry
                .data_groups
                .first()
                .ok_or_else(|| invalid("concat input partition has no data group"))?
                .name;
            let in_grid = obs.grid(spec.input_partition, first_group)?;
            let out_grid = remap_grid(
                &in_grid,
                in_entry,
                in_cat,
                out_catalogue.as_ref(),
                merged_map,
                spec.scan_offset,
            )?;
            let out_entry = out_catalogue.partition(spec.out_partition);
            let extents = [
                out_grid.times_s.len(),
                out_grid.baselines.len(),
                out_entry.frequencies_hz.len(),
                out_entry.correlations.len(),
            ];
            let storage = Msv4StorageOptions {
                dataset_name: spec.dataset_name.clone(),
                creator: creator.clone(),
                creation_date: creation_date.clone(),
                chunks: resolved_xradio_chunks(extents),
                codec: Msv4Codec::BloscLz4,
            };
            let group_refs: Vec<&str> = plan.groups.iter().map(String::as_str).collect();
            let mut writer = set.dataset(
                out_catalogue.as_ref(),
                spec.out_partition,
                &group_refs,
                &out_grid,
                &storage,
            )?;
            // A full time chunk must fit even with one integration per read.
            // Either the remapped batch and packed columns cover it, or the
            // writer reserves it for all groups on the first partial batch.
            let required = writer.buffer_bytes();
            if required > memory_bytes {
                return Err(ObservationError::OverBudget {
                    what: "one MSv4 concat output time chunk",
                    required,
                    budget: memory_bytes,
                });
            }
            if let Some(pointing) = pointings[spec.input_index]
                .as_ref()
                .and_then(|planned| planned.read_for(spec.input_partition))
            {
                let mut series = obs.pointing(pointing)?;
                series.antennas = remap_pointing_antennas(&series.antennas, &merged_map.antennas);
                writer.write_pointing(out_catalogue.as_ref(), &series)?;
            }

            let read_groups = partition_read_groups(in_entry, &plan.groups)?;
            let chunk_times = writer.chunk_times();
            let read = lockstep::read(
                obs,
                spec.input_partition,
                &read_groups,
                Roles::ALL,
                (batch_bytes, Some(chunk_times)),
                |batches| {
                    total_rows += write_remapped_batches(
                        &mut writer,
                        batches,
                        src.weight_scale,
                        &plan.groups,
                        in_entry,
                        in_cat,
                        &out_catalogue,
                        spec,
                        &merged_map.fields,
                    )?;
                    Ok(())
                },
            )?;
            total_batches += read.batches;
            total_samples += read.samples;
            writer.finish()?;
        }
        set.finish()?;
        Ok(())
    })();

    if let Err(err) = write_result {
        if replacing.is_some() {
            let _ = std::fs::remove_dir_all(&target);
        }
        return Err(err);
    }

    if let Some(replacement) = replacing
        && let Some(leftover) = replacement.publish(&target)?
    {
        let _ = std::fs::remove_dir_all(leftover);
    }

    Ok(ConcatReport {
        concatvis: request.concatvis.clone(),
        inputs: inputs.into_iter().map(|i| i.path).collect(),
        rows: total_rows,
        samples: total_samples,
        batches: total_batches,
        notices: losses,
    })
}

fn merge_maps(
    opened: &[OpenedInput],
    tolerance: MergeTolerance,
) -> Result<casa_observation::Merged, ObservationError> {
    let catalogues: Vec<&Catalogue> = opened.iter().map(|input| &input.catalogue).collect();
    merge(&catalogues, &tolerance)
}

fn open_inputs(inputs: &[CreationInput]) -> Result<Vec<OpenedInput>, ObservationError> {
    let mut opened = Vec::with_capacity(inputs.len());
    for input in inputs {
        let options = OpenOptions::default();
        let (observation, catalogue): (Box<dyn Observation>, Catalogue) =
            if is_msv4_store(&input.path) {
                let obs = Msv4Observation::open_with(&input.path, &options)?;
                let cat = obs.catalogue().as_ref().clone();
                (Box::new(obs), cat)
            } else {
                let obs = Msv2Observation::open_with(&input.path, &options)?;
                let ids = obs.catalogue().partition_ids();
                let windows: Vec<u32> = ids.iter().map(|id| obs.spectral_window_id(*id)).collect();
                let fields = obs
                    .measurement_set()
                    .field()
                    .map_err(|error| ObservationError::Storage(Box::new(error)))?;
                let sources = (0..obs.catalogue().fields.len())
                    .map(|row| {
                        fields
                            .source_id(row)
                            .map_err(|error| ObservationError::Storage(Box::new(error)))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let mut cat = obs.catalogue().as_ref().clone();
                name_msv4_entities(&mut cat, &windows, &sources);
                (Box::new(obs), cat)
            };
        let mut first: Vec<Option<usize>> = vec![None; catalogue.observations.len()];
        for (idx, partition) in catalogue.partitions.iter().enumerate() {
            let obs_idx = partition.observation.0 as usize;
            if let Some(slot) = first.get_mut(obs_idx) {
                *slot = Some(slot.map_or(idx, |prev| prev.min(idx)));
            }
        }
        let mut appearance: Vec<(ObservationId, usize)> = first
            .iter()
            .enumerate()
            .map(|(id, order)| (ObservationId(id as u32), order.unwrap_or(usize::MAX)))
            .collect();
        appearance.sort_by_key(|(_, order)| *order);
        let appearance = appearance.into_iter().map(|(id, _)| id).collect();
        opened.push(OpenedInput {
            path: input.path.clone(),
            weight_scale: input.weight_scale as f32,
            observation,
            catalogue,
            appearance,
        });
    }
    Ok(opened)
}

fn build_output_plan(
    opened: &[OpenedInput],
    concatvis: &Path,
    tolerance: MergeTolerance,
) -> Result<OutputPlan, ObservationError> {
    let mut merged = merge_maps(opened, tolerance)?;
    let scan_offsets = compute_scan_offsets(opened, &merged)?;

    let has_corrected = opened.iter().any(|input| {
        input
            .catalogue
            .partitions
            .iter()
            .any(|p| p.data_group("corrected").is_some())
    });
    let has_model = opened.iter().any(|input| {
        input
            .catalogue
            .partitions
            .iter()
            .any(|p| p.data_group("model").is_some())
    });
    let mut groups = vec!["base".to_string()];
    if has_corrected {
        groups.push("corrected".to_string());
    }
    if has_model {
        groups.push("model".to_string());
    }

    let mut losses: Vec<String> = merged.notices.clone();
    let total_partitions: usize = opened.iter().map(|i| i.catalogue.partitions.len()).sum();
    if total_partitions == 0 {
        return Err(invalid("concat inputs contain no visibility partitions"));
    }
    let stem = concatvis.file_name().map_or_else(
        || "dataset".to_string(),
        |name| {
            let s = name.to_string_lossy();
            s.strip_suffix(".ps.zarr")
                .or_else(|| s.strip_suffix(".ms"))
                .unwrap_or(&s)
                .to_string()
        },
    );
    let width = total_partitions.saturating_sub(1).to_string().len();

    // Disambiguate window names across unmerged windows.
    let window_names = unique_window_names(&merged.windows);

    let mut out_scans: Vec<ScanEntry> = Vec::new();
    let mut scan_lookup: BTreeMap<(i32, Vec<String>), ScanId> = BTreeMap::new();
    let mut out_partitions: Vec<PartitionEntry> = Vec::with_capacity(total_partitions);
    let mut specs = Vec::with_capacity(total_partitions);
    let mut counter = 0usize;

    for (input_index, input) in opened.iter().enumerate() {
        let map = &merged.inputs[input_index];
        let cat = &input.catalogue;
        for id in cat.partition_ids() {
            let offset = scan_offsets[input_index][cat.partition(id).observation.0 as usize];
            let (part_entry, spec) = convert_partition_entry(PartitionConvertCtx {
                input_index,
                id,
                out_pid: PartitionId(out_partitions.len() as u32),
                cat,
                map,
                offset,
                window_names: &window_names,
                groups: &groups,
                stem: &stem,
                counter,
                width,
                out_scans: &mut out_scans,
                scan_lookup: &mut scan_lookup,
                losses: &mut losses,
            })?;
            out_partitions.push(part_entry);
            specs.push(spec);
            counter += 1;
        }
    }

    // Ensure every merged window whose partitions share a name has consistent reference frequency.
    for partition in &mut out_partitions {
        let window = &mut merged.windows[partition.window.0 as usize];
        window.name = partition.spectral_window.clone();
    }

    let catalogue = Catalogue {
        antennas: merged.antennas,
        fields: merged.fields,
        scans: out_scans,
        observations: merged.observations,
        partitions: out_partitions,
        windows: merged.windows,
        sources: merged.sources,
        states: merged.states,
        processors: merged.processors,
    };

    losses.sort();
    losses.dedup();
    Ok(OutputPlan {
        groups,
        partitions: specs,
        catalogue,
        merged_inputs: merged.inputs,
        losses,
    })
}

struct PartitionConvertCtx<'a> {
    input_index: usize,
    id: PartitionId,
    out_pid: PartitionId,
    cat: &'a Catalogue,
    map: &'a casa_observation::InputMap,
    offset: i32,
    window_names: &'a [String],
    groups: &'a [String],
    stem: &'a str,
    counter: usize,
    width: usize,
    out_scans: &'a mut Vec<ScanEntry>,
    scan_lookup: &'a mut BTreeMap<(i32, Vec<String>), ScanId>,
    losses: &'a mut Vec<String>,
}

fn convert_partition_entry(
    ctx: PartitionConvertCtx<'_>,
) -> Result<(PartitionEntry, PartitionSpec), ObservationError> {
    let entry = ctx.cat.partition(ctx.id);
    let merged_window = ctx.map.windows[entry.window.0 as usize];

    let mut part_scans = Vec::new();
    for &scan_id in &entry.scans {
        let orig = &ctx.cat.scans[scan_id.0 as usize];
        let num = orig.number.ok_or_else(|| {
            invalid("a scan without a casacore number cannot be offset in concat")
        })? + ctx.offset;
        let intents = scan_intents_key(orig, entry);
        let key = (num, intents.clone());
        let out_scan_id = *ctx.scan_lookup.entry(key).or_insert_with(|| {
            let next = ScanId(ctx.out_scans.len() as u32);
            ctx.out_scans.push(ScanEntry {
                name: num.to_string(),
                number: Some(num),
                intents,
            });
            next
        });
        if !part_scans.contains(&out_scan_id) {
            part_scans.push(out_scan_id);
        }
    }
    part_scans.sort();

    let mut fields: Vec<FieldId> = entry
        .fields
        .iter()
        .map(|f| ctx.map.fields[f.0 as usize])
        .collect();
    fields.sort_unstable();
    fields.dedup();

    let baselines = entry
        .baselines
        .iter()
        .map(|b| {
            let a1 = ctx.map.antennas[b.antenna1.0 as usize];
            let a2 = ctx.map.antennas[b.antenna2.0 as usize];
            if a1 > a2 {
                return Err(ObservationError::Unsupported {
                    what: "combining a baseline whose antennas the merge puts in the other order",
                });
            }
            Ok(casa_observation::OrderedBaseline {
                antenna1: a1,
                antenna2: a2,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let receptors = entry
        .receptors
        .iter()
        .map(|(a, r)| (ctx.map.antennas[a.0 as usize], r.clone()))
        .collect();
    let states = entry
        .states
        .iter()
        .map(|s| ctx.map.states[s.0 as usize])
        .collect();

    let (_, initial) = entry
        .initialization_group()
        .ok_or_else(|| invalid("concat input partition has no data group"))?;
    let data_groups = ctx
        .groups
        .iter()
        .map(|group| {
            // The dataset writer checks that all groups share flags, weights
            // and UVW. Only a group we synthesize inherits those roles.
            if let Some((_, existing)) = entry.data_group(group) {
                return existing.clone();
            }
            let mut generated = initial.clone();
            generated.name.clone_from(group);
            let reason = if group == "corrected" {
                "corrected data group of an input without it (base is written)"
            } else {
                generated.units = VisibilityUnits::Jansky;
                "model data group of an input without it (CASA initial model is written)"
            };
            ctx.losses.push(Loss::Defaulted(reason.into()).to_string());
            generated
        })
        .collect();

    let spw_name = ctx.window_names[merged_window.0 as usize].clone();
    let out_entry = PartitionEntry {
        window: merged_window,
        spectral_window: spw_name,
        observation: ctx.map.observations[entry.observation.0 as usize],
        feeds: entry.feeds,
        processor: entry.processor.map(|p| ctx.map.processors[p.0 as usize]),
        frequencies_hz: entry.frequencies_hz.clone(),
        channel_widths_hz: entry.channel_widths_hz.clone(),
        frequency_frame: entry.frequency_frame,
        time_scale: entry.time_scale,
        time_origin: entry.time_origin,
        baselines,
        correlations: entry.correlations.clone(),
        receptors,
        fields,
        scans: part_scans,
        states,
        data_groups,
        intents: entry.intents.clone(),
    };
    let stem = ctx.stem;
    let counter = ctx.counter;
    let width = ctx.width;
    let spec = PartitionSpec {
        input_index: ctx.input_index,
        input_partition: ctx.id,
        out_partition: ctx.out_pid,
        dataset_name: format!("{stem}_{counter:0width$}"),
        scan_offset: ctx.offset,
    };
    Ok((out_entry, spec))
}

fn unique_window_names(windows: &[casa_observation::WindowEntry]) -> Vec<String> {
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut names = Vec::with_capacity(windows.len());
    for (idx, w) in windows.iter().enumerate() {
        let base = if w.name.is_empty() {
            format!("spw_{idx}")
        } else {
            w.name.clone()
        };
        let count = seen.entry(base.clone()).or_default();
        if *count == 0 {
            names.push(base);
        } else {
            names.push(format!("{base}_{idx}"));
        }
        *count += 1;
    }
    names
}

fn compute_scan_offsets(
    opened: &[OpenedInput],
    merged: &casa_observation::Merged,
) -> Result<Vec<Vec<i32>>, ObservationError> {
    let mut destination: Vec<ScanSession> = Vec::new();
    let mut offsets = Vec::with_capacity(opened.len());
    for (index, input) in opened.iter().enumerate() {
        let catalogue = &input.catalogue;
        let map = &merged.inputs[index];
        let mut own: Vec<Option<[i32; 2]>> = vec![None; catalogue.observations.len()];
        for entry in &catalogue.partitions {
            for scan in &entry.scans {
                let number = catalogue.scans[scan.0 as usize].number.ok_or_else(|| {
                    invalid("a scan without a casacore number cannot be offset in concat")
                })?;
                let range = &mut own[entry.observation.0 as usize];
                *range = Some(range.map_or([number, number], |[low, high]| {
                    [low.min(number), high.max(number)]
                }));
            }
        }
        let offset = if index == 0 {
            vec![0; own.len()]
        } else {
            let smallest = own
                .iter()
                .flatten()
                .map(|range| range[0])
                .min()
                .unwrap_or(0);
            let incoming: Vec<IncomingSession> = (0..own.len())
                .map(|session| IncomingSession {
                    own: session as i32,
                    written: map.observations[session].0 as i32,
                    counterpart: map.counterparts[session],
                })
                .collect();
            offsets_for_input(&destination, &incoming, smallest)
        };
        for session in &input.appearance {
            let session = session.0 as usize;
            let Some([low, high]) = own[session] else {
                continue;
            };
            let written = map.observations[session].0 as i32;
            let range = [low + offset[session], high + offset[session]];
            match destination.iter_mut().find(|known| known.id == written) {
                Some(known) => {
                    known.scans = [known.scans[0].min(range[0]), known.scans[1].max(range[1])];
                }
                None => destination.push(ScanSession {
                    id: written,
                    scans: range,
                }),
            }
        }
        offsets.push(offset);
    }
    Ok(offsets)
}

fn offsets_for_input(
    destination: &[ScanSession],
    incoming: &[IncomingSession],
    smallest: i32,
) -> Vec<i32> {
    let largest = destination
        .iter()
        .map(|session| session.scans[1])
        .fold(0, i32::max);
    let default = (largest + 1 - smallest).max(0);
    let matched: Vec<i32> = incoming
        .iter()
        .filter(|session| session.counterpart)
        .map(|session| session.written)
        .collect();
    let mut by_id = BTreeMap::new();
    for (index, session) in destination.iter().enumerate() {
        let offset = if index != 0 && matched.contains(&session.id) {
            destination[index - 1].scans[1] + 1 - smallest
        } else {
            session.scans[0] - 1
        };
        by_id.insert(session.id, offset.max(0));
    }
    incoming
        .iter()
        .map(|session| {
            if session.written == session.own {
                0
            } else {
                by_id.get(&session.written).copied().unwrap_or(default)
            }
        })
        .collect()
}

fn scan_intents_key(orig: &ScanEntry, entry: &PartitionEntry) -> Vec<String> {
    let mut intents = orig.intents.clone();
    for intent in &entry.intents {
        if !intents.contains(intent) {
            intents.push(intent.clone());
        }
    }
    intents.sort();
    intents.dedup();
    intents
}

fn out_scan_lookup_map(out_cat: &Catalogue) -> BTreeMap<(i32, Vec<String>), ScanId> {
    let mut scan_lookup = BTreeMap::new();
    for (idx, scan) in out_cat.scans.iter().enumerate() {
        if let Some(num) = scan.number {
            let mut intents = scan.intents.clone();
            intents.sort();
            intents.dedup();
            scan_lookup.insert((num, intents), ScanId(idx as u32));
        }
    }
    scan_lookup
}

fn remap_grid(
    in_grid: &TimeBaselineGrid,
    in_entry: &PartitionEntry,
    in_cat: &Catalogue,
    out_cat: &Catalogue,
    map: &casa_observation::InputMap,
    scan_offset: i32,
) -> Result<TimeBaselineGrid, ObservationError> {
    let scan_lookup = out_scan_lookup_map(out_cat);
    let baselines = in_grid
        .baselines
        .iter()
        .map(|b| casa_observation::OrderedBaseline {
            antenna1: map.antennas[b.antenna1.0 as usize],
            antenna2: map.antennas[b.antenna2.0 as usize],
        })
        .collect();
    let field_per_time = in_grid
        .field_per_time
        .iter()
        .map(|f| map.fields[f.0 as usize])
        .collect();
    let scan_per_time = in_grid
        .scan_per_time
        .iter()
        .map(|s| {
            let orig = &in_cat.scans[s.0 as usize];
            let num = orig.number.expect("checked scan number") + scan_offset;
            let key = (num, scan_intents_key(orig, in_entry));
            scan_lookup
                .get(&key)
                .copied()
                .ok_or_else(|| invalid(format!("missing remapped scan {num}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(TimeBaselineGrid {
        time_scale: in_grid.time_scale,
        time_origin: in_grid.time_origin,
        interval_s: in_grid.interval_s,
        times_s: in_grid.times_s.clone(),
        baselines,
        field_per_time,
        scan_per_time,
    })
}

fn remap_pointing_antennas(
    antennas: &BTreeMap<AntennaId, AntennaPointing>,
    map: &[AntennaId],
) -> BTreeMap<AntennaId, AntennaPointing> {
    antennas
        .iter()
        .map(|(id, samples)| (map[id.0 as usize], samples.clone()))
        .collect()
}

fn partition_read_groups(
    in_entry: &PartitionEntry,
    groups: &[String],
) -> Result<Vec<String>, ObservationError> {
    let mut read = Vec::new();
    for group in groups {
        if in_entry.data_group(group).is_some() {
            read.push(group.clone());
        } else if group == "corrected" && in_entry.data_group("base").is_none() {
            return Err(invalid("concat input partition lacks base data group"));
        }
    }
    if read.is_empty() {
        return Err(invalid(
            "concat input partition has no readable data groups",
        ));
    }
    Ok(read)
}

#[expect(
    clippy::too_many_arguments,
    reason = "remaps one batch group tuple cleanly without copying whole partitions"
)]
fn write_remapped_batches(
    writer: &mut casa_ms::observation_io::Msv4Writer,
    batches: &[VisibilityBatch<'_>],
    weight_scale: f32,
    out_groups: &[String],
    in_entry: &PartitionEntry,
    in_cat: &Catalogue,
    out_catalogue: &Arc<Catalogue>,
    spec: &PartitionSpec,
    field_map: &[FieldId],
) -> Result<usize, ObservationError> {
    let primary = &batches[0];
    let out_scan_lookup = out_scan_lookup_map(out_catalogue);
    let times = primary.times();
    let samples = primary.samples();
    let channels = primary.channel_count();
    let per_channel_weights = primary
        .group
        .weights
        .is_some_and(|weights| weights.strides()[1] != 0);
    let timing = primary.timing;
    let interval = sharing_of(timing.interval_s);
    let exposure = sharing_of(timing.exposure_s);

    let mut read_index_for_group = BTreeMap::new();
    let mut next_read = 0usize;
    for group in out_groups {
        if in_entry.data_group(group).is_some() {
            read_index_for_group.insert(group.as_str(), Some(next_read));
            next_read += 1;
        } else if group == "corrected" {
            read_index_for_group.insert(group.as_str(), Some(0));
        } else {
            read_index_for_group.insert(group.as_str(), None);
        }
    }

    let mut buffers = Vec::with_capacity(out_groups.len());
    for (dg_idx, group_name) in out_groups.iter().enumerate() {
        let mut buf = BatchBuffers::default();
        let roles = if dg_idx == 0 {
            Roles::ALL
        } else {
            Roles {
                values: true,
                flags: false,
                weights: false,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            }
        };
        let header = BatchHeader {
            partition: spec.out_partition,
            data_group: dg_idx,
            times,
            first_channel: 0,
            channels,
            correlations: CorrelationAxis::All,
            roles,
            weights_per_channel: per_channel_weights,
            weight_rule: WeightRule::Stored,
            interval,
            exposure,
        };
        let mut fill = buf.begin(header, out_catalogue)?;
        let arrays = fill.arrays();
        if let Some(src_idx) = read_index_for_group[group_name.as_str()] {
            copy_values(
                batches[src_idx]
                    .group
                    .values
                    .expect("requested values role"),
                &mut arrays.values,
            );
        } else {
            fill_initial_model(
                &mut arrays.values,
                &out_catalogue.partition(spec.out_partition).correlations,
                samples,
                channels,
            );
        }
        if dg_idx == 0 {
            copy_flags(
                primary.group.flags.expect("requested flags role"),
                &mut arrays.flags,
            );
            copy_scaled_weights(
                primary.group.weights.expect("requested weights role"),
                weight_scale,
                per_channel_weights,
                &mut arrays.weights,
            );
            copy_uvw(
                primary.group.uvw.expect("requested uvw role"),
                &mut arrays.uvw,
            );
            let time_offsets = primary.time.offsets_s();
            arrays.time_offsets_s.resize(times, 0.0);
            for (t, slot) in arrays.time_offsets_s.iter_mut().enumerate() {
                *slot = time_offsets[t];
            }
            if let Some(centroid) = timing.centroid {
                let centroid_offsets = centroid.offsets_s();
                arrays.centroid_offsets_s.resize(samples, 0.0);
                for (s, slot) in arrays.centroid_offsets_s.iter_mut().enumerate() {
                    *slot = centroid_offsets[s];
                }
            }
            copy_shared(timing.interval_s, samples, &mut arrays.interval_s);
            copy_shared(timing.exposure_s, samples, &mut arrays.exposure_s);
            arrays.field.resize(times, FieldId(0));
            for (t, slot) in arrays.field.iter_mut().enumerate() {
                *slot = field_map[primary.field[t].0 as usize];
            }
            arrays.scan.resize(times, ScanId(0));
            let in_scans = primary.scan.expect("requested scan role");
            for (t, slot) in arrays.scan.iter_mut().enumerate() {
                let orig = &in_cat.scans[in_scans[t].0 as usize];
                let num = orig.number.expect("checked scan number") + spec.scan_offset;
                let key = (num, scan_intents_key(orig, in_entry));
                *slot = out_scan_lookup[&key];
            }
        } else {
            arrays.time_offsets_s.resize(times, 0.0);
            let time_offsets = primary.time.offsets_s();
            for (t, slot) in arrays.time_offsets_s.iter_mut().enumerate() {
                *slot = time_offsets[t];
            }
            arrays.field.resize(times, FieldId(0));
            for (t, slot) in arrays.field.iter_mut().enumerate() {
                *slot = field_map[primary.field[t].0 as usize];
            }
        }
        fill.finish()?;
        buffers.push(buf);
    }
    let out_batches: Vec<VisibilityBatch<'_>> = buffers
        .iter()
        .map(|b| b.batch().expect("filled batch"))
        .collect();
    writer.write_groups(&out_batches)?;
    Ok(samples)
}

fn sharing_of(shared: Option<Shared<'_, f64>>) -> Sharing<f64> {
    match shared {
        Some(Shared::PerSample(_)) => Sharing::PerSample,
        Some(Shared::PerTime(_)) => Sharing::PerTime,
        Some(Shared::Constant(v)) => Sharing::Constant(v),
        None => Sharing::Constant(0.0),
    }
}

fn copy_values(view: ArrayView3<'_, Complex32>, out: &mut Vec<Complex32>) {
    out.clear();
    out.extend(view.iter().copied());
}

fn copy_flags(view: ArrayView3<'_, bool>, out: &mut Vec<bool>) {
    out.clear();
    out.extend(view.iter().copied());
}

fn copy_scaled_weights(
    view: ArrayView3<'_, f32>,
    scale: f32,
    per_channel: bool,
    out: &mut Vec<f32>,
) {
    out.clear();
    if per_channel {
        out.extend(
            view.iter()
                .map(|&w| if w.is_finite() { w * scale } else { w }),
        );
    } else {
        let (samples, _, corrs) = view.dim();
        out.reserve(samples * corrs);
        for s in 0..samples {
            for c in 0..corrs {
                let w = view[[s, 0, c]];
                out.push(if w.is_finite() { w * scale } else { w });
            }
        }
    }
}

fn copy_uvw(uvw: casa_core::measures::UvwView<'_>, out: &mut Vec<f64>) {
    let view = uvw.metres();
    out.clear();
    out.extend(view.iter().copied());
}

fn copy_shared(shared: Option<Shared<'_, f64>>, samples: usize, out: &mut Vec<f64>) {
    match shared {
        Some(Shared::PerSample(values)) => {
            out.clear();
            out.extend(values.iter().take(samples).copied());
        }
        Some(Shared::PerTime(values)) => {
            out.clear();
            out.extend(values.iter().copied());
        }
        _ => out.clear(),
    }
}

fn fill_initial_model(
    out: &mut Vec<Complex32>,
    corrs: &[casa_core::Correlation],
    samples: usize,
    channels: usize,
) {
    let proto: Vec<Complex32> = corrs
        .iter()
        .map(|c| initial_model_visibility(c.casacore_code()))
        .collect();
    out.clear();
    out.reserve(samples * channels * corrs.len());
    for _ in 0..(samples * channels) {
        out.extend_from_slice(&proto);
    }
}

fn unused_sibling(path: &Path) -> Result<PathBuf, ObservationError> {
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .ok_or_else(|| invalid(format!("concatvis {} names no file", path.display())))?;
    let parent = path.parent().unwrap_or_else(|| Path::new(""));
    let pid = std::process::id();
    (0..1000)
        .map(|n| parent.join(format!(".{name}.concat-{pid}-{n}")))
        .find(|candidate| std::fs::symlink_metadata(candidate).is_err())
        .ok_or_else(|| invalid(format!("no unused staging name beside {}", path.display())))
}
