// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-boundary execution of `statwt` on MSv4 stores.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::Complex32;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::{
    OpenOptions, UpdateSession, open_update, with_calibration_observation,
};
use casa_ms::schema::main_table::initial_model_visibility;
use casa_ms::{MsSelection, ResolvedMsSelectionRow};
use casa_observation::{
    AccessRequest, AliasScope, BatchBuffers, CorrelationRequest, Grouping, ObservationError,
    PartitionId, PatchValues, ReadEvent, Roles, TimeSelection, UpdateTarget, WeightChannels,
    WeightRequest, WritableRole,
};
use ndarray::{Array3, s};

use super::channels::Channels;
use super::classic::Moments;
use super::compute::{GroupSamples, is_weight_rejected, variance_to_weight};
use super::grouping::Boundary;
use super::{Samples, StatWtOptions, StatWtSummary, add_summary, estimate_variances};
use crate::solve::observation_selection::GainObservationSelection;

struct SampleRecord {
    row: ResolvedMsSelectionRow,
    array: i32,
    scan: i32,
    state: i32,
    partition: PartitionId,
    slot: usize,
    exposure: f64,
    sample: Samples,
}

struct ComputedRow {
    spw_id: i32,
    partition: PartitionId,
    slot: usize,
    weights: Vec<f32>,
}

/// Run CASA `statwt` on an MSv4 store, returning summary statistics and optionally
/// persisting per-channel weights and flags when `preview` is false.
/// With `flag_backup`, save a restorable version before persisting changes.
pub fn estimate_statwt_msv4(
    path: &Path,
    selection: &MsSelection,
    options: &StatWtOptions,
    preview: bool,
    flag_backup: bool,
) -> Result<StatWtSummary, ObservationError> {
    options
        .validate()
        .map_err(|reason| ObservationError::InvalidRequest {
            reason: reason.into(),
        })?;

    let (selected_partitions, resolved, records, channels, batch_bytes) =
        collect_records_and_channels(path, selection, options)?;

    let mut grouped: super::grouping::GroupedRows<'_> = BTreeMap::new();
    let mut computed = Vec::with_capacity(records.len());
    for rec in &records {
        grouped
            .entry((rec.array, rec.row.data_desc_id))
            .or_default()
            .push((
                &rec.row,
                Boundary {
                    scan: rec.scan,
                    state: rec.state,
                    field: if options.combine.fields {
                        0
                    } else {
                        rec.row.field_id
                    },
                },
                rec.exposure,
            ));
        computed.push(ComputedRow {
            spw_id: rec.row.spectral_window_id,
            partition: rec.partition,
            slot: rec.slot,
            weights: Vec::new(),
        });
    }
    let groups = super::grouping::split_groups(grouped, options.time_bin, options.sliding)
        .map_err(|err| ObservationError::InvalidRequest {
            reason: err.to_string(),
        })?;

    let mut summary = Moments::default();
    for group in groups {
        let channel_plan = &channels[&group.rows[0].spectral_window_id];
        let group_samples: Vec<Samples> = group
            .rows
            .iter()
            .map(|row| records[row.row_index].sample.clone())
            .collect();
        let [n_corr, n_chan] = group_samples[0].shape();
        if n_chan != channel_plan.fit.len()
            || group_samples.iter().any(|s| s.shape() != [n_corr, n_chan])
        {
            return Err(ObservationError::InvalidBatch {
                reason: "visibility shape disagrees with spectral window".into(),
            });
        }
        let mut previous_window = 0..0;
        let mut variances = Vec::new();
        for (index, (&row, sample)) in group.rows.iter().zip(&group_samples).enumerate() {
            let window = group.window(index, options.time_bin, options.sliding);
            if window != previous_window {
                variances = estimate_variances(
                    GroupSamples::PerRow(&group_samples[window.clone()]),
                    &group.exposures[window.clone()],
                    channel_plan,
                    options,
                );
                previous_window = window;
            }
            let exposure = group.exposures[index];
            let weights: Vec<_> = variances
                .iter()
                .map(|&variance| variance_to_weight(exposure, variance))
                .collect();
            add_summary(
                &mut |weight, count| summary.add_repeated(f64::from(weight), count),
                sample.as_ref(),
                &weights,
                channel_plan,
                true,
                options.combine.correlations,
            );
            computed[row.row_index].weights = weights;
        }
    }

    drop(records);

    if !preview {
        let mut session = open_statwt_update(path)?;
        if flag_backup {
            session.save_flag_backup(
                selected_partitions
                    .iter()
                    .map(|&id| (id, STATWT_FLAG_TARGET)),
                "statwt",
                "Flags before statwt",
                batch_bytes,
            )?;
        }
        persist_msv4_updates(
            &session,
            &selected_partitions,
            &resolved,
            &channels,
            &computed,
            batch_bytes,
            options,
        )?;
    }

    Ok(StatWtSummary {
        mean: summary.mean(),
        variance: summary.sample_variance(),
    })
}

type CollectedStatWt = (
    Vec<PartitionId>,
    GainObservationSelection,
    Vec<SampleRecord>,
    BTreeMap<i32, Channels>,
    usize,
);

fn collect_records_and_channels(
    path: &Path,
    selection: &MsSelection,
    options: &StatWtOptions,
) -> Result<CollectedStatWt, ObservationError> {
    with_calibration_observation(
        path,
        |_| Ok(()),
        |input| {
            let resolved = GainObservationSelection::resolve_msv4_field_scan_spw(
                &input,
                selection,
                "MSv4 statwt only supports field, scan, and whole-window spw selection",
            )?;
            let catalogue = input.observation.catalogue();
            let read_group = if options.data_column.raw() {
                "base"
            } else {
                "corrected"
            };
            let mut selected_partitions = Vec::new();
            let mut spw_ids = Vec::new();
            for id in catalogue.partition_ids() {
                let partition = catalogue.partition(id);
                let persisted = &input.partitions[id.0 as usize];
                if !resolved.holds_partition(partition, persisted) {
                    continue;
                }
                if !options.data_column.raw() && partition.data_group("corrected").is_none() {
                    return Err(ObservationError::InvalidRequest {
                        reason: "statwt requires the corrected data group".into(),
                    });
                }
                selected_partitions.push(id);
                spw_ids.push(persisted.window as i32);
            }
            if selected_partitions.is_empty() {
                return Err(ObservationError::InvalidRequest {
                    reason: "MeasurementSet has zero selected rows".into(),
                });
            }
            let channels = super::channels::prepare_spws(input.subtables, &spw_ids, options)
                .map_err(|err| ObservationError::InvalidRequest {
                    reason: err.to_string(),
                })?;
            let ddid_table = input.subtables.data_description().map_err(|err| {
                ObservationError::InvalidRequest {
                    reason: err.to_string(),
                }
            })?;

            let mut state_ids: BTreeMap<&[String], i32> = BTreeMap::new();
            let mut records = Vec::new();
            for &id in &selected_partitions {
                let partition = catalogue.partition(id);
                let part_has_model =
                    options.data_column.residual() && partition.data_group("model").is_some();
                let state = if options.combine.states {
                    0
                } else {
                    let next_id = i32::try_from(state_ids.len()).unwrap_or(i32::MAX);
                    *state_ids
                        .entry(partition.intents.as_slice())
                        .or_insert(next_id)
                };
                collect_partition_records(
                    &input,
                    id,
                    read_group,
                    part_has_model,
                    state,
                    &resolved,
                    &ddid_table,
                    options,
                    &mut records,
                )?;
            }
            if records.is_empty() {
                return Err(ObservationError::InvalidRequest {
                    reason: "MeasurementSet has zero selected rows".into(),
                });
            }
            Ok((
                selected_partitions,
                resolved,
                records,
                channels,
                (input.available_bytes / 2).max(1),
            ))
        },
    )?
}

#[expect(
    clippy::too_many_arguments,
    reason = "reads one partition's occupied statwt samples into the accumulator"
)]
fn collect_partition_records(
    input: &casa_ms::observation_io::CalibrationObservation<'_>,
    id: PartitionId,
    read_group: &str,
    has_model: bool,
    state: i32,
    resolved: &GainObservationSelection,
    ddid_table: &casa_ms::MsDataDescription<'_>,
    options: &StatWtOptions,
    records: &mut Vec<SampleRecord>,
) -> Result<(), ObservationError> {
    let catalogue = input.observation.catalogue();
    let partition = catalogue.partition(id);
    let persisted = &input.partitions[id.0 as usize];
    let array = persisted.array.unwrap_or(0);
    let pol_id = ddid_table
        .polarization_id(persisted.data_description as usize)
        .map_err(|err| ObservationError::InvalidRequest {
            reason: err.to_string(),
        })?;
    let corr_init: Vec<Complex32> = partition
        .correlations
        .iter()
        .map(|c| initial_model_visibility(c.casacore_code()))
        .collect();
    let req = AccessRequest {
        partitions: vec![id],
        data_group: read_group.to_owned(),
        roles: Roles {
            values: true,
            flags: true,
            weights: true,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: true,
            scan: true,
        },
        channels: 0..partition.frequencies_hz.len(),
        correlations: CorrelationRequest::ALL,
        times: TimeSelection::All,
        fields: resolved.fields.clone(),
        weights: WeightRequest::Stored,
        grouping: Grouping::None,
        batch_bytes: input.available_bytes / if has_model { 2 } else { 1 },
    };
    let mut trav = input.observation.bind_read(&req)?;
    let data_plan = trav.estimate.partitions.pop().expect("one partition");
    let mut blocks = data_plan.time_runs.blocks(data_plan.times_per_batch);
    let mut model_trav = if has_model {
        let mut mreq = req.clone();
        mreq.data_group = "model".to_owned();
        let model = input.observation.bind_read(&mreq)?;
        // Local sample indices agree only for identical blocks of grid times.
        // Field IDs can select different runs in each group of this partition.
        let model_plan = &model.estimate.partitions[0];
        if !data_plan
            .time_runs
            .blocks(data_plan.times_per_batch)
            .eq(model_plan.time_runs.blocks(model_plan.times_per_batch))
        {
            return Err(ObservationError::InvalidBatch {
                reason: "statwt data and model batches cover different grid times".into(),
            });
        }
        Some(model)
    } else {
        None
    };
    let mut bufs = BatchBuffers::default();
    let mut m_bufs = BatchBuffers::default();
    let zero = MjdHighPrec::new(0.0, 0.0);
    while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs)? {
        let m_batch = match model_trav.as_mut() {
            Some(mt) => loop {
                match mt.next(&mut m_bufs)? {
                    Some(ReadEvent::Batch(mb)) => break Some(mb),
                    Some(_) => continue,
                    None => {
                        return Err(ObservationError::InvalidBatch {
                            reason: "model data group ended early".into(),
                        });
                    }
                }
            },
            None => None,
        };
        let vals = batch.group.values.expect("values requested");
        let flags = batch.group.flags.expect("flags requested");
        let weights = batch.group.weights.expect("weights requested");
        let m_vals = m_batch.as_ref().map(|mb| mb.group.values.expect("model"));
        let per_time = batch.samples_per_time().max(1);
        let first_slot = blocks.next().expect("one block per batch").start * per_time;
        let n_chan = partition.frequencies_hz.len();
        let n_corr = partition.correlations.len();
        for time_index in 0..batch.times() {
            let scan_id = batch.scan.map(|scans| scans[time_index]);
            if !resolved.holds_scan(scan_id) {
                continue;
            }
            let scan_number = scan_id
                .and_then(|s| batch.catalogue.scans[s.0 as usize].number)
                .unwrap_or(-1);
            let field_id = batch.field[time_index].0 as i32;
            let time_mjd = batch.time.seconds_since(time_index, zero);
            let scan = if options.combine.scans {
                0
            } else {
                scan_number
            };
            for (baseline_offset, baseline) in batch.baselines.iter().enumerate() {
                let sample = time_index * per_time + baseline_offset;
                if !flags
                    .slice(s![sample, .., ..])
                    .iter()
                    .zip(weights.slice(s![sample, .., ..]).iter())
                    .any(|(&flagged, &weight)| !flagged || weight.is_finite())
                {
                    continue;
                }
                let exposure = batch.exposure_s(sample).unwrap_or(1.0);
                let mut v_buf = Vec::with_capacity(n_corr * n_chan);
                let mut f_buf = Vec::with_capacity(n_corr * n_chan);
                for chan in 0..n_chan {
                    for corr in 0..n_corr {
                        let mut v = vals[[sample, chan, corr]];
                        if options.data_column.residual() {
                            let m = m_vals.map_or(corr_init[corr], |mv| mv[[sample, chan, corr]]);
                            v -= m;
                        }
                        v_buf.push(v);
                        f_buf.push(flags[[sample, chan, corr]]);
                    }
                }
                let row_index = records.len();
                let row = ResolvedMsSelectionRow {
                    row_index,
                    field_id,
                    data_desc_id: persisted.data_description as i32,
                    spectral_window_id: persisted.window as i32,
                    polarization_id: pol_id,
                    antenna1_id: baseline.antenna1.0 as i32,
                    antenna2_id: baseline.antenna2.0 as i32,
                    flag_row: false,
                    time_mjd_seconds: time_mjd,
                };
                records.push(SampleRecord {
                    row,
                    array,
                    scan,
                    state,
                    partition: id,
                    slot: first_slot + sample,
                    exposure,
                    sample: Samples::from_cell_order([n_corr, n_chan], v_buf, f_buf),
                });
            }
        }
    }
    Ok(())
}

const STATWT_WEIGHT_TARGET: usize = 0;
const STATWT_FLAG_TARGET: usize = 1;

fn open_statwt_update(path: &Path) -> Result<UpdateSession, ObservationError> {
    let targets = [
        UpdateTarget {
            aliases: AliasScope::Accept,
            ..UpdateTarget::new("base", WritableRole::Weights)
        },
        UpdateTarget {
            aliases: AliasScope::Accept,
            ..UpdateTarget::new("base", WritableRole::Flags)
        },
    ];
    open_update(path, &OpenOptions::default(), &targets)
}

fn persist_msv4_updates(
    session: &UpdateSession,
    selected_partitions: &[PartitionId],
    resolved: &GainObservationSelection,
    channels: &BTreeMap<i32, Channels>,
    computed: &[ComputedRow],
    batch_bytes: usize,
    options: &StatWtOptions,
) -> Result<(), ObservationError> {
    let obs = session.observation();
    let catalogue = obs.catalogue();
    for &id in selected_partitions {
        let partition = catalogue.partition(id);
        let req = AccessRequest {
            partitions: vec![id],
            data_group: "base".to_owned(),
            roles: Roles {
                values: false,
                flags: true,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: false,
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: resolved.fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes,
        };
        let mut trav = obs.bind_read(&req)?;
        let plan = trav.estimate.partitions.pop().expect("one partition");
        let mut blocks = plan.time_runs.blocks(plan.times_per_batch);
        let mut updater = session.updater(&req, &[STATWT_WEIGHT_TARGET, STATWT_FLAG_TARGET])?;
        let mut bufs = BatchBuffers::default();
        while let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs)? {
            // Grouping reorders row references only. Results remain in grid order,
            // even when the groups select different times or pad different baselines.
            let block = blocks.next().expect("one block per batch");
            let first = block.start * batch.samples_per_time();
            let end = block.end * batch.samples_per_time();
            let start = computed.partition_point(|row| (row.partition, row.slot) < (id, first));
            let stop = computed.partition_point(|row| (row.partition, row.slot) < (id, end));
            let rows = &computed[start..stop];
            let Some(head) = rows.first() else { continue };
            let ch_plan = &channels[&head.spw_id];
            let flags = batch.group.flags.expect("flags requested");
            let weights = batch.group.weights.expect("weights requested");
            let shape = batch.shape();
            let n_corr = shape[2];
            let mut out_weights: Array3<f32> = weights.to_owned();
            let mut set_flags = Array3::<bool>::from_elem(shape, false);
            // The MSv4 cursor delivers dense [sample, channel, correlation]
            // cubes, including a stored weight for every channel.
            let output = out_weights.as_slice_mut().expect("MSv4 weight cube");
            let flags = flags.as_slice().expect("MSv4 flag cube");
            let set = set_flags.as_slice_mut().expect("C-order flag mask");
            let mut any_written = false;
            for row in rows {
                let first_channel = (row.slot - first) * shape[1];
                for (bin, bounds) in ch_plan.bins.iter().enumerate() {
                    let start = (first_channel + bounds.start) * n_corr;
                    let end = (first_channel + bounds.end) * n_corr;
                    let bin_weights = &mut output[start..end];
                    let bin_flags = &flags[start..end];
                    let bin_set = &mut set[start..end];
                    for corr in 0..n_corr {
                        let weight = row.weights[bin * n_corr + corr];
                        let rejected = is_weight_rejected(weight, options.weight_range);
                        for ((weights, flags), set) in bin_weights
                            .chunks_exact_mut(n_corr)
                            .zip(bin_flags.chunks_exact(n_corr))
                            .zip(bin_set.chunks_exact_mut(n_corr))
                        {
                            // The cursor folds padding into FLAG. Only flagged
                            // cells need a weight check to distinguish padding
                            // from a preflagged acquisition.
                            let flagged = flags[corr];
                            let target = &mut weights[corr];
                            if !flagged || target.is_finite() {
                                any_written = true;
                                *target = if rejected { 0.0 } else { weight };
                                if rejected && !flagged {
                                    set[corr] = true;
                                }
                            }
                        }
                    }
                }
            }
            if any_written {
                let patches = [
                    PatchValues::Weights {
                        values: out_weights.view(),
                        channels: WeightChannels::Delivered,
                    },
                    PatchValues::Flags {
                        set: Some(set_flags.view()),
                        clear: None,
                    },
                ];
                updater.write(&batch, &patches)?;
            }
        }
        updater.finish()?;
    }
    Ok(())
}

#[cfg(test)]
mod observation_tests {
    use super::*;
    use crate::statwt::{
        StatWtAlgorithm, StatWtChannelBin, StatWtCombine, StatWtDataColumn, StatWtTimeBin,
    };

    #[test]
    fn msv4_rejects_invalid_weight_range_and_nan_algorithm_options_before_open() {
        let missing = Path::new("/nonexistent/msv4.ps.zarr");
        let base = StatWtOptions {
            data_column: StatWtDataColumn::Data,
            algorithm: StatWtAlgorithm::Classic,
            minimum_samples: 2,
            combine: StatWtCombine::default(),
            time_bin: StatWtTimeBin::Timestamps(1),
            sliding: false,
            channel_bin: StatWtChannelBin::Window,
            fit_spw: String::new(),
            exclude_channels: false,
            weight_range: None,
        };
        for opts in [
            StatWtOptions {
                weight_range: Some([2.0, 1.0]),
                ..base.clone()
            },
            StatWtOptions {
                weight_range: Some([f64::NAN, 1.0]),
                ..base.clone()
            },
            StatWtOptions {
                algorithm: StatWtAlgorithm::HingesFences { fence: f64::NAN },
                ..base.clone()
            },
            StatWtOptions {
                algorithm: StatWtAlgorithm::Chauvenet {
                    zscore: f64::NAN,
                    maxiter: -1,
                },
                ..base
            },
        ] {
            let err =
                estimate_statwt_msv4(missing, &MsSelection::new(), &opts, true, false).unwrap_err();
            assert!(
                matches!(err, ObservationError::InvalidRequest { .. }),
                "unexpected error: {err}"
            );
        }
    }
}
