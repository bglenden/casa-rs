// SPDX-License-Identifier: LGPL-3.0-or-later
//! Concatenating MSv2 and MSv4 observations directly into an MSv4 processing
//! set through `Msv4ProcessingSetWriter`.

mod admission;
mod copy;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use casa_core::quanta::time::utc_now_iso8601;
use casa_ms::observation_io::creation::{
    CreationInput, Ledger, Loss, Replacement, catalogue_bytes, grid_bytes, lockstep, losses,
    merge_bound, name_msv4_entities, pointing_plan,
};
use casa_ms::observation_io::{
    Msv2Observation, Msv4Codec, Msv4Observation, Msv4ProcessingSetWriter, Msv4StorageOptions,
    Msv4Writer, OpenOptions, is_msv4_store,
};
use casa_observation::{
    AntennaId, AntennaPointing, Catalogue, FieldId, MergeTolerance, Observation, ObservationError,
    ObservationId, PartitionEntry, PartitionId, Roles, ScanEntry, ScanId, TimeBaselineGrid,
    VisibilityUnits, merge,
};
use casa_tables::Table;

use self::admission::{
    ChosenBatch, admit_grant_increase, choose_batch_times, declaration_transient_bytes,
    output_extra_bound, output_plan_bytes, path_label_bytes, registry_window_bytes,
    retained_pointing_plan_bytes, scan_lookup_bytes, scan_offsets_bound, strings_bytes,
    writer_retained_bytes,
};
use self::copy::write_remapped_batches;
use super::{ConcatReport, ConcatRequest, check_concat_losses, earliest_of, invalid};
use crate::convert::resolved_xradio_chunks;

enum OpenedObs {
    Msv2(Box<Msv2Observation>),
    Msv4(Box<Msv4Observation>),
}

impl OpenedObs {
    fn as_obs(&self) -> &dyn Observation {
        match self {
            Self::Msv2(obs) => obs.as_ref(),
            Self::Msv4(obs) => obs.as_ref(),
        }
    }

    fn msv2(&self) -> Option<&Msv2Observation> {
        match self {
            Self::Msv2(obs) => Some(obs),
            Self::Msv4(_) => None,
        }
    }

    fn is_msv4(&self) -> bool {
        matches!(self, Self::Msv4(_))
    }
}

struct OpenedInput {
    path: PathBuf,
    weight_scale: f32,
    observation: OpenedObs,
    catalogue: Arc<Catalogue>,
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

struct PartitionPlan {
    read_groups: Vec<String>,
    extents: [usize; 4],
    chunks: [u64; 4],
    writer_retained: usize,
    declaration_transient: usize,
    registry_added: usize,
    chosen: ChosenBatch,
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
    raw_inputs: Vec<CreationInput>,
    existing_output: Option<PathBuf>,
    tolerance: MergeTolerance,
    memory_bytes: usize,
) -> Result<ConcatReport, ObservationError> {
    let replacing = existing_output
        .as_deref()
        .map(|_| Replacement::hold(&request.concatvis))
        .transpose()?;
    let target = if replacing.is_some() {
        unused_sibling(&request.concatvis)?
    } else {
        request.concatvis.clone()
    };

    let mut ledger = Ledger::new(memory_bytes);
    let opened = open_and_order_inputs(raw_inputs, existing_output, &mut ledger)?;
    let ordered_paths: Vec<PathBuf> = opened.iter().map(|input| input.path.clone()).collect();

    let catalogues_bytes: usize = opened
        .iter()
        .map(|input| catalogue_bytes(&input.catalogue))
        .sum();
    let plan_bound = merge_bound(catalogues_bytes)
        .saturating_add(scan_offsets_bound(&opened))
        .saturating_add(output_extra_bound(&opened));
    ledger.admit("the MSv4 concat output plan", plan_bound)?;
    let plan = build_output_plan(&opened, &request.concatvis, tolerance)?;
    ledger.trim(
        "the MSv4 concat output plan",
        plan_bound,
        output_plan_bytes(&plan),
    )?;
    let out_catalogue = Arc::new(plan.catalogue);

    let mut losses = plan.losses;
    let mut losses_charge = strings_bytes(&losses);
    ledger.admit("MSv4 concat notices", losses_charge)?;
    let pointings = plan_inputs(
        &opened,
        &plan.groups,
        request.copypointing,
        &mut losses,
        &mut losses_charge,
        &mut ledger,
    )?;

    let out_scan_lookup = out_scan_lookup_map(&out_catalogue);
    ledger.admit(
        "MSv4 concat scan lookup",
        scan_lookup_bytes(&out_scan_lookup),
    )?;

    let partition_plans = preflight_partitions(
        &opened,
        &plan.partitions,
        &plan.groups,
        &out_catalogue,
        &mut ledger,
    )?;

    let creator = format!("casa-rs concat {}", env!("CARGO_PKG_VERSION"));
    let creation_date = utc_now_iso8601();
    let set = Msv4ProcessingSetWriter::create(&target)?;
    let mut total_batches = 0usize;
    let mut total_samples = 0usize;
    let mut total_rows = 0usize;

    let write_result =
        (|| -> Result<(), ObservationError> {
            for (spec, part_plan) in plan.partitions.iter().zip(&partition_plans) {
                let src = &opened[spec.input_index];
                let obs = src.observation.as_obs();
                let merged_map = &plan.merged_inputs[spec.input_index];
                let in_cat = src.catalogue.as_ref();
                let in_entry = in_cat.partition(spec.input_partition);
                let first_group = &in_entry
                    .data_groups
                    .first()
                    .ok_or_else(|| invalid("concat input partition has no data group"))?
                    .name;
                let in_grid_bound = grid_bytes(part_plan.extents[0], part_plan.extents[1]);
                let in_grid = ledger.during("an input partition's grid", in_grid_bound, |_| {
                    obs.grid(spec.input_partition, first_group)
                })?;
                ledger.admit(
                    "MSv4 concat dataset declaration",
                    part_plan
                        .registry_added
                        .saturating_add(part_plan.writer_retained)
                        .saturating_add(part_plan.declaration_transient),
                )?;
                let out_grid = remap_grid(
                    &in_grid,
                    in_entry,
                    in_cat,
                    merged_map,
                    spec.scan_offset,
                    &out_scan_lookup,
                )?;
                drop(in_grid);
                let storage = Msv4StorageOptions {
                    dataset_name: spec.dataset_name.clone(),
                    creator: creator.clone(),
                    creation_date: creation_date.clone(),
                    chunks: part_plan.chunks,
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
                drop(out_grid);
                ledger.release(part_plan.declaration_transient);
                if let Some(planned) = pointings[spec.input_index]
                    .as_ref()
                    .and_then(|planned| planned.read_for(spec.input_partition))
                {
                    let available = ledger.remaining();
                    let mut read = planned.clone();
                    read.budget_bytes = read.budget_bytes.min(available);
                    let mut series = obs.pointing(&read)?;
                    let samples = series
                        .antennas
                        .values()
                        .map(|own| own.times_s().len())
                        .sum::<usize>();
                    let pointing_ws = series.held_bytes().saturating_add(
                        Msv4Writer::pointing_write_workspace_bytes(samples, series.antennas.len()),
                    );
                    ledger.during("MSv4 concat pointing write", pointing_ws, |_| {
                        series.antennas =
                            remap_pointing_antennas(series.antennas, &merged_map.antennas);
                        writer.write_pointing(out_catalogue.as_ref(), &series)
                    })?;
                }

                let chunk_times = writer.chunk_times();
                let chosen = &part_plan.chosen;
                let read_budget = chosen.times.saturating_mul(chosen.in_per_time);
                ledger.during("MSv4 concat working set", chosen.working_set, |_| {
                    let read = lockstep::read(
                        obs,
                        spec.input_partition,
                        &part_plan.read_groups,
                        Roles::ALL,
                        (read_budget, Some(chunk_times)),
                        |batches| {
                            debug_assert!(batches[0].times() <= chosen.times);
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
                                &out_scan_lookup,
                            )?;
                            Ok(())
                        },
                    )?;
                    total_batches += read.batches;
                    total_samples += read.samples;
                    writer.finish()?;
                    Ok(())
                })?;
                ledger.release(part_plan.writer_retained);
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
        inputs: ordered_paths,
        rows: total_rows,
        samples: total_samples,
        batches: total_batches,
        notices: losses,
    })
}

fn open_and_order_inputs(
    raw_inputs: Vec<CreationInput>,
    existing_output: Option<PathBuf>,
    ledger: &mut Ledger,
) -> Result<Vec<OpenedInput>, ObservationError> {
    let appending_unlisted = existing_output
        .as_ref()
        .is_some_and(|out| !raw_inputs.iter().any(|input| input.path == *out));
    let mut to_open = Vec::with_capacity(raw_inputs.len() + usize::from(appending_unlisted));
    if appending_unlisted && let Some(out) = existing_output.clone() {
        to_open.push((true, CreationInput::new(out)));
    }
    for input in raw_inputs {
        to_open.push((false, input));
    }
    let mut timed = Vec::with_capacity(to_open.len());
    for (pinned_first, input) in to_open {
        let opened = open_input(&input, ledger)?;
        let time = if pinned_first {
            f64::NEG_INFINITY
        } else {
            earliest_of(opened.observation.as_obs(), ledger)?
        };
        timed.push((time, opened));
    }
    timed.sort_by(|a, b| a.0.total_cmp(&b.0));
    if let Some(output) = existing_output
        && !appending_unlisted
        && timed.first().is_none_or(|(_, input)| input.path != output)
    {
        return Err(invalid(
            "concatvis included in vis must be the chronologically first input",
        ));
    }
    Ok(timed.into_iter().map(|(_, input)| input).collect())
}

fn open_input(input: &CreationInput, ledger: &mut Ledger) -> Result<OpenedInput, ObservationError> {
    let options = OpenOptions::default();
    let mut granted = 0;
    let (observation, catalogue): (OpenedObs, Arc<Catalogue>) = if is_msv4_store(&input.path) {
        let obs = Msv4Observation::open_granted(&input.path, &options, &mut |total| {
            admit_grant_increase(ledger, "an MSv4 input's opening", &mut granted, total)
        })?;
        let kept = obs.held_bytes();
        ledger.trim("an MSv4 input's opening", granted, kept)?;
        let cat = Arc::clone(obs.catalogue());
        (OpenedObs::Msv4(Box::new(obs)), cat)
    } else {
        let obs = Msv2Observation::open_granted(&input.path, &options, &mut |total| {
            admit_grant_increase(ledger, "an MSv2 input's opening", &mut granted, total)
        })?;
        let kept = obs.retained_bytes();
        ledger.trim("an MSv2 input's opening", granted, kept)?;
        let ids = obs.catalogue().partition_ids();
        let field_count = obs.catalogue().fields.len();
        let cat_bound = catalogue_bytes(obs.catalogue())
            .saturating_add(ids.len().saturating_mul(size_of::<u32>()))
            .saturating_add(field_count.saturating_mul(size_of::<i32>()));
        ledger.admit("an MSv2 input's MSv4 catalogue", cat_bound)?;
        let windows: Vec<u32> = ids.iter().map(|id| obs.spectral_window_id(*id)).collect();
        let fields = obs
            .measurement_set()
            .field()
            .map_err(|error| ObservationError::Storage(Box::new(error)))?;
        let sources = (0..field_count)
            .map(|row| {
                fields
                    .source_id(row)
                    .map_err(|error| ObservationError::Storage(Box::new(error)))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut cat = obs.catalogue().as_ref().clone();
        name_msv4_entities(&mut cat, &windows, &sources);
        drop(windows);
        drop(sources);
        let cat_kept = catalogue_bytes(&cat);
        ledger.trim("an MSv2 input's MSv4 catalogue", cat_bound, cat_kept)?;
        (OpenedObs::Msv2(Box::new(obs)), Arc::new(cat))
    };
    let obs_len = catalogue.observations.len();
    let appearance_bound = obs_len.saturating_mul(
        size_of::<Option<usize>>()
            + size_of::<(ObservationId, usize)>()
            + size_of::<ObservationId>(),
    );
    ledger.admit("an input's session order", appearance_bound)?;
    let mut first: Vec<Option<usize>> = vec![None; obs_len];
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
    let appearance: Vec<ObservationId> = appearance.into_iter().map(|(id, _)| id).collect();
    let appearance_kept = appearance
        .capacity()
        .saturating_mul(size_of::<ObservationId>())
        .saturating_add(path_label_bytes(&input.path));
    ledger.trim(
        "an input's session order",
        appearance_bound,
        appearance_kept,
    )?;
    Ok(OpenedInput {
        path: input.path.clone(),
        weight_scale: input.weight_scale as f32,
        observation,
        catalogue,
        appearance,
    })
}

fn plan_inputs(
    opened: &[OpenedInput],
    groups: &[String],
    copy_pointing: bool,
    losses_out: &mut Vec<String>,
    losses_charge: &mut usize,
    ledger: &mut Ledger,
) -> Result<Vec<Option<pointing_plan::PointingPlan>>, ObservationError> {
    let mut pointings = Vec::with_capacity(opened.len());
    for input in opened {
        let inv = if let Some(msv2) = input.observation.msv2() {
            let scan_bound = losses::msv2_scan_bytes_for(msv2, losses::Store::Msv4);
            ledger.during("an input's loss scans", scan_bound, |_| {
                losses::inventory_msv2(&input.path, msv2, groups, losses::Store::Msv4)
            })?
        } else {
            let scan_bound = losses::msv4_scan_bytes(&input.path);
            ledger.during("an input's loss scans", scan_bound, |_| {
                losses::inventory(&input.path, &input.catalogue, groups, losses::Store::Msv4)
            })?
        };
        let is_msv4 = input.observation.is_msv4();
        check_concat_losses(&inv, is_msv4, true, copy_pointing)?;
        losses_out.extend(inv.into_iter().map(|loss| loss.to_string()));
        if copy_pointing {
            let obs = input.observation.as_obs();
            let (msv2_ms, pointing_rows) = match input.observation.msv2() {
                Some(msv2) => {
                    let ms = msv2.measurement_set();
                    let rows = ms
                        .subtable(casa_ms::SubtableId::Pointing)
                        .map_or(0, Table::row_count);
                    (Some(ms), Some(rows))
                }
                None => (None, None),
            };
            let base_bound = pointing_plan::planning_bytes_for(&input.path, obs, pointing_rows, 0)?;
            let (pointing, lost) = ledger.during("an input's pointing scan", base_bound, |l| {
                let budget = l.remaining();
                if budget == 0 {
                    return Err(ObservationError::OverBudget {
                        what: "an input's pointing scan",
                        required: l.held().saturating_add(1),
                        budget: l.budget(),
                    });
                }
                pointing_plan::plan_on(&input.path, obs, msv2_ms, losses::Store::Msv4, budget)
            })?;
            ledger.admit(
                "retained pointing plan",
                retained_pointing_plan_bytes(
                    input.catalogue.partitions.len(),
                    input.catalogue.antennas.len(),
                ),
            )?;
            losses_out.extend(lost.into_iter().map(|loss| loss.to_string()));
            pointings.push(Some(pointing));
        } else {
            let (_, lost) = match input.observation.msv2() {
                Some(msv2) => pointing_plan::omitted_msv2(msv2.measurement_set()),
                None => pointing_plan::omitted(&input.path)?,
            };
            losses_out.extend(lost.into_iter().map(|loss| loss.to_string()));
            pointings.push(None);
        }
        let updated = strings_bytes(losses_out);
        ledger.trim("MSv4 concat notices", *losses_charge, updated)?;
        *losses_charge = updated;
    }
    Ok(pointings)
}

fn preflight_partitions(
    opened: &[OpenedInput],
    specs: &[PartitionSpec],
    out_groups: &[String],
    out_catalogue: &Catalogue,
    ledger: &mut Ledger,
) -> Result<Vec<PartitionPlan>, ObservationError> {
    let mut plans = Vec::with_capacity(specs.len());
    let mut seen_windows = BTreeSet::new();
    let mut registry_bytes = 0usize;
    for spec in specs {
        let src = &opened[spec.input_index];
        let obs = src.observation.as_obs();
        let in_entry = src.catalogue.partition(spec.input_partition);
        let read_groups = partition_read_groups(in_entry, out_groups)?;
        let sizing = lockstep::Sizing::of(obs, spec.input_partition, &read_groups, Roles::ALL)?;
        let out_entry = out_catalogue.partition(spec.out_partition);
        let extents = [
            sizing.times(),
            sizing.samples_per_time(),
            out_entry.frequencies_hz.len(),
            out_entry.correlations.len(),
        ];
        if extents[0] == 0 {
            return Err(invalid("concat input partition has no integrations"));
        }
        let chunks = resolved_xradio_chunks(extents);
        let registry_added = if seen_windows.insert(out_entry.spectral_window.clone()) {
            registry_window_bytes(out_entry)
        } else {
            0
        };
        let writer_retained = writer_retained_bytes(extents[0], extents[1], out_groups.len());
        let declaration_transient =
            declaration_transient_bytes(out_catalogue, spec.out_partition, &extents);
        let decl_peak = ledger
            .held()
            .saturating_add(registry_bytes)
            .saturating_add(registry_added)
            .saturating_add(writer_retained)
            .saturating_add(declaration_transient);
        if decl_peak > ledger.budget() {
            return Err(ObservationError::OverBudget {
                what: "MSv4 concat dataset declaration",
                required: decl_peak,
                budget: ledger.budget(),
            });
        }
        let fixed_held = ledger
            .held()
            .saturating_add(registry_bytes)
            .saturating_add(registry_added)
            .saturating_add(writer_retained);
        let chosen = choose_batch_times(
            &sizing,
            self::admission::BatchShape {
                is_msv4: src.observation.is_msv4(),
                out_extents: extents,
                out_chunks: chunks,
                out_groups: out_groups.len(),
            },
            fixed_held,
            ledger.budget(),
        )?;
        registry_bytes = registry_bytes.saturating_add(registry_added);
        plans.push(PartitionPlan {
            read_groups,
            extents,
            chunks,
            writer_retained,
            declaration_transient,
            registry_added,
            chosen,
        });
    }
    Ok(plans)
}

fn merge_maps(
    opened: &[OpenedInput],
    tolerance: MergeTolerance,
) -> Result<casa_observation::Merged, ObservationError> {
    let catalogues: Vec<&Catalogue> = opened
        .iter()
        .map(|input| input.catalogue.as_ref())
        .collect();
    merge(&catalogues, &tolerance)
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
        let cat = input.catalogue.as_ref();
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
        let catalogue = input.catalogue.as_ref();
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
    map: &casa_observation::InputMap,
    scan_offset: i32,
    scan_lookup: &BTreeMap<(i32, Vec<String>), ScanId>,
) -> Result<TimeBaselineGrid, ObservationError> {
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
    antennas: BTreeMap<AntennaId, AntennaPointing>,
    map: &[AntennaId],
) -> BTreeMap<AntennaId, AntennaPointing> {
    antennas
        .into_iter()
        .map(|(id, samples)| (map[id.0 as usize], samples))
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
