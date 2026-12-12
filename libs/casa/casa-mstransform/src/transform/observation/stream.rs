// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming batch execution for observation-boundary transforms.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use casa_core::measures::MjdHighPrec;
use casa_numerics::continuum::{RowWeights, fit_polynomial_row};
use casa_observation::{Catalogue, FieldId, Observation, Roles, ScanId};
use ndarray::{Array2, Array3};
use num_complex::Complex32;

use casa_ms::observation_io::creation::{lockstep, pointing_plan};
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::observation_io::{Msv4Codec, Msv4ProcessingSetWriter, Msv4StorageOptions};

use super::super::{MsTransformError, TimeAverageOptions, TimeUvwAverage};
use super::process::{
    ActiveBinMeta, ContinuumPartitionSpec, PartitionPlan, RowFlags, TimeSchedule, bin_exceeded,
    sample_kept,
};
use super::write::{TransformedTimeChunk, map_obs_err, write_chunk};
use crate::convert::resolved_xradio_chunks;

#[expect(
    clippy::too_many_arguments,
    reason = "streams transformed batches per partition cleanly"
)]
pub(super) fn write_partition(
    set: &Msv4ProcessingSetWriter,
    obs: &dyn Observation,
    in_cat: &Catalogue,
    out_cat: &Arc<Catalogue>,
    plan: &PartitionPlan,
    selection: &ObservationSelection,
    keep_flags: bool,
    hanning: bool,
    collapse_scalar_weights: bool,
    smoothing: &mut Option<super::super::convolution::SpectrumOperator<'_>>,
    creator: &str,
    creation_date: &str,
    (batch_bytes, memory_bytes): (usize, usize),
) -> Result<usize, MsTransformError> {
    let entry = out_cat.partition(plan.out_pid);
    let extents = [
        plan.out_grid.times_s.len(),
        plan.out_grid.baselines.len(),
        entry.frequencies_hz.len(),
        entry.correlations.len(),
    ];
    let mut chunks = resolved_xradio_chunks(extents);
    let mut read_batch_bytes = batch_bytes;
    if plan.regrid.is_some() {
        // Regridding can make the output much wider than the input. Bound
        // both the streamed batch and the writer's pending chunk in that
        // case. Count multiple copies for packing and chunk encoding.
        let output_time_bytes = extents[1]
            .saturating_mul(extents[2])
            .saturating_mul(extents[3])
            .saturating_mul(plan.out_groups.len() * size_of::<Complex32>() + 5)
            .saturating_mul(4);
        if output_time_bytes > memory_bytes / 8 {
            return Err(map_obs_err(
                casa_observation::ObservationError::OverBudget {
                    what: "one regridded integration",
                    required: output_time_bytes,
                    budget: memory_bytes / 8,
                },
            ));
        }
        let input_channels = in_cat.partition(plan.input_pid).frequencies_hz.len();
        let expansion = extents[2].div_ceil(input_channels).max(1);
        read_batch_bytes = (batch_bytes / expansion).max(1);
        let chunk_times = (memory_bytes / 8 / output_time_bytes.max(1)).max(1);
        chunks[0] = chunks[0].min(chunk_times as u64);
    }
    let storage = Msv4StorageOptions {
        dataset_name: plan.dataset_name.clone(),
        creator: creator.to_string(),
        creation_date: creation_date.to_string(),
        chunks,
        codec: Msv4Codec::BloscLz4,
    };
    let group_refs: Vec<&str> = plan.out_groups.iter().map(String::as_str).collect();
    let mut writer = set
        .dataset(
            out_cat.as_ref(),
            plan.out_pid,
            &group_refs,
            &plan.out_grid,
            &storage,
        )
        .map_err(map_obs_err)?;
    let out_ants: BTreeSet<_> = plan
        .out_grid
        .baselines
        .iter()
        .flat_map(|bl| [bl.antenna1, bl.antenna2])
        .collect();
    if !in_cat.partition(plan.input_pid).baselines.is_empty() {
        let in_grid = obs
            .grid(plan.input_pid, &plan.read_groups[0])
            .map_err(map_obs_err)?;
        let span = in_grid
            .times_s
            .first()
            .copied()
            .zip(in_grid.times_s.last().copied())
            .or_else(|| {
                plan.out_grid
                    .times_s
                    .first()
                    .copied()
                    .zip(plan.out_grid.times_s.last().copied())
            });
        if let Some((first_s, last_s)) = span {
            let half_int = 0.5 * in_grid.interval_s.max(0.0);
            let p_req = casa_observation::PointingRequest {
                partition: plan.input_pid,
                direction: casa_observation::PointingDirection::Beam,
                antennas: out_ants.into_iter().collect(),
                times: (first_s - half_int)..=(last_s + half_int),
                budget_bytes: batch_bytes,
            };
            match obs.pointing(&p_req) {
                Ok(series) if series.store_has_pointing && !series.antennas.is_empty() => {
                    writer
                        .write_pointing(out_cat.as_ref(), &series)
                        .map_err(map_obs_err)?;
                }
                Ok(_) | Err(casa_observation::ObservationError::Unsupported { .. }) => {}
                Err(err) => return Err(map_obs_err(err)),
            }
        }
    }

    let _ = pointing_plan::PointingPlan::default();
    let chunk_times = writer.chunk_times().max(1);
    let frame_change = entry.frequency_frame != in_cat.partition(plan.input_pid).frequency_frame;
    let written = match &plan.schedule {
        TimeSchedule::Direct { kept_times, .. } => stream_direct_batches(
            &mut writer,
            obs,
            out_cat,
            plan,
            selection,
            RowFlags::new(keep_flags, frame_change),
            hanning,
            collapse_scalar_weights,
            smoothing,
            kept_times,
            read_batch_bytes,
            chunk_times,
        )?,
        TimeSchedule::Averaged {
            options: ta,
            bin_map,
            expected_baselines,
        } => stream_averaged_batches(
            &mut writer,
            obs,
            in_cat,
            out_cat,
            plan,
            selection,
            keep_flags,
            hanning,
            collapse_scalar_weights,
            *ta,
            bin_map,
            expected_baselines,
            batch_bytes,
            chunk_times,
        )?,
    };
    writer.finish().map_err(map_obs_err)?;
    Ok(written)
}

#[expect(
    clippy::too_many_arguments,
    reason = "streams non-time-averaged transformed chunks"
)]
fn stream_direct_batches(
    writer: &mut casa_ms::observation_io::Msv4Writer,
    obs: &dyn Observation,
    out_cat: &Arc<Catalogue>,
    plan: &PartitionPlan,
    selection: &ObservationSelection,
    row_flags: RowFlags,
    hanning: bool,
    collapse_scalar_weights: bool,
    smoothing: &mut Option<super::super::convolution::SpectrumOperator<'_>>,
    kept_times: &[bool],
    batch_bytes: usize,
    chunk_times: usize,
) -> Result<usize, MsTransformError> {
    let n_groups = plan.read_groups.len();
    let n_bl = plan.kept_baselines.len();
    let n_chan = plan.output_channels();
    let n_corr = plan.corr_indices.len();
    let out_corrs = &out_cat.partition(plan.out_pid).correlations;
    let mut in_time_cursor = 0usize;
    let mut written_samples = 0usize;

    lockstep::read_with_weights(
        obs,
        plan.input_pid,
        &plan.read_groups,
        (Roles::ALL, plan.weights),
        (batch_bytes, Some(chunk_times)),
        |batches| {
            let b0 = &batches[0];
            let in_b = b0.samples_per_time();
            let kept_indices: Vec<usize> = (0..b0.times())
                .filter(|&t| kept_times[in_time_cursor + t])
                .collect();
            in_time_cursor += b0.times();
            if kept_indices.is_empty() {
                return Ok(());
            }
            let out_t = kept_indices.len();
            let out_s = out_t * n_bl;
            let mut values_by_group = vec![Array3::zeros((out_s, n_chan, n_corr)); n_groups];
            let mut flags = Array3::from_elem((out_s, n_chan, n_corr), true);
            let mut weights = Array3::from_elem((out_s, n_chan, n_corr), f32::NAN);
            let mut uvw = Array2::from_elem((out_s, 3), f64::NAN);
            let mut times_s = Vec::with_capacity(out_t);
            let mut field_per_time = Vec::with_capacity(out_t);
            let mut scan_per_time = Vec::with_capacity(out_t);
            let mut centroid_offsets_s = vec![f64::NAN; out_s];
            let mut interval_s = vec![0.0; out_s];
            let mut exposure_s = vec![0.0; out_s];

            let in_scans = b0.scan.expect("requested scan role");
            let in_uvw = b0.group.uvw.expect("requested uvw role").metres();
            let in_flags = b0.group.flags.expect("requested flags role");
            let in_weights = b0.group.weights.expect("requested weights role");
            let time_offsets = b0.time.offsets_s();
            let centroids = b0.timing.centroid.map(|c| c.offsets_s());

            for (ot, &it) in kept_indices.iter().enumerate() {
                times_s.push(time_offsets[it]);
                field_per_time.push(b0.field[it]);
                scan_per_time.push(in_scans[it]);
                let projection = plan
                    .regrid
                    .as_ref()
                    .map(|grid| {
                        grid.integration(
                            b0.time.seconds_since(it, MjdHighPrec::new(0.0, 0.0)),
                            b0.field[it].0 as usize,
                        )
                    })
                    .transpose()
                    .map_err(|error| casa_observation::ObservationError::InvalidRequest {
                        reason: error.to_string(),
                    })?;
                for (ob, &ib) in plan.kept_baselines.iter().enumerate() {
                    let os = ot * n_bl + ob;
                    let is = it * in_b + ib;
                    if !sample_kept(
                        b0,
                        is,
                        &plan.sel_channels,
                        &plan.corr_indices,
                        selection,
                        row_flags,
                    ) {
                        continue;
                    }
                    for k in 0..3 {
                        uvw[[os, k]] = in_uvw[[is, k]];
                    }
                    centroid_offsets_s[os] = centroids.map_or(time_offsets[it], |c| c[is]);
                    interval_s[os] = b0
                        .timing
                        .interval_s
                        .map_or(plan.out_grid.interval_s, |v| shared_at(v, it, is));
                    exposure_s[os] = b0
                        .timing
                        .exposure_s
                        .map_or(interval_s[os], |v| shared_at(v, it, is));

                    for dg in 0..n_groups {
                        let in_vals = batches[dg].group.values.expect("requested values");
                        let ctx = SpectrumCtx {
                            in_vals,
                            in_flags,
                            in_weights,
                            sample: is,
                            sel_channels: &plan.sel_channels,
                            chan_bins: &plan.chan_bins,
                            corr_indices: &plan.corr_indices,
                            continuum: plan.continuum.as_ref(),
                            hanning,
                            model_unit_weights: plan.model_unit_weights,
                            regridding: plan.regrid.is_some(),
                        };
                        let (vals_row, flags_row, wts_row) = process_sample_spectrum(&ctx);
                        let (vals_row, flags_row, wts_row) = if let Some(kernel) =
                            smoothing.as_mut()
                        {
                            super::super::convolution::process_single_dish(
                                kernel,
                                || {
                                    let catalogue = obs.catalogue();
                                    let part = catalogue.partition(plan.input_pid);
                                    let scan =
                                        catalogue.scans[in_scans[it].0 as usize].number.ok_or(
                                            "MSv4 spectral fits require numeric scans (#2600)",
                                        )?;
                                    // Use the same feed convention as the MSv2 row writer.
                                    let feed = part.feeds.unwrap_or([0, 0])[0];
                                    Ok(super::super::SpectrumRow {
                                        row: (in_time_cursor - b0.times()) * in_b + is,
                                        selection_row: written_samples + os,
                                        window: plan.spw_id,
                                        parallel_hands: None,
                                        scan,
                                        antenna: part.baselines[ib].antenna1.0 as i32,
                                        feed: feed as i32,
                                        time: b0.time.seconds_since(it, MjdHighPrec::new(0.0, 0.0)),
                                        interval: interval_s[os],
                                    })
                                },
                                vals_row,
                                flags_row,
                                wts_row,
                            )?
                        } else {
                            (vals_row, flags_row, wts_row)
                        };
                        let (vals_row, flags_row, wts_row) =
                            match &projection {
                                Some(grid) => grid.spectrum(vals_row, flags_row, wts_row).map_err(
                                    |error| casa_observation::ObservationError::InvalidRequest {
                                        reason: error.to_string(),
                                    },
                                )?,
                                None => (vals_row, flags_row, wts_row),
                            };
                        for p in 0..n_corr {
                            for c in 0..n_chan {
                                values_by_group[dg][[os, c, p]] = vals_row[[p, c]];
                                if dg == 0 {
                                    flags[[os, c, p]] = flags_row[[p, c]];
                                    weights[[os, c, p]] = wts_row[[p, c]];
                                }
                            }
                        }
                    }
                }
            }
            written_samples += write_chunk(
                writer,
                out_cat,
                plan.out_pid,
                &plan.out_groups,
                TransformedTimeChunk {
                    times_s,
                    field_per_time,
                    scan_per_time,
                    values_by_group,
                    flags,
                    weights,
                    uvw,
                    centroid_offsets_s,
                    interval_s,
                    exposure_s,
                },
                collapse_scalar_weights,
                out_corrs,
            )
            .map_err(|e| casa_observation::ObservationError::InvalidRequest {
                reason: e.to_string(),
            })?;
            Ok(())
        },
    )
    .map_err(map_obs_err)?;
    Ok(written_samples)
}

struct ActiveSampleBin {
    first_in_t: usize,
    last_in_t: usize,
    out_slot: usize,
    bin_start_time_s: f64,
    first_time_s: f64,
    last_time_s: f64,
    first_field: FieldId,
    first_scan: ScanId,
    first_uvw: [f64; 3],
    uvw_avg: TimeUvwAverage,
    uvw_weight_sum: f64,
    uvw_has_unflagged: bool,
    uvw_count: usize,
    exposure: f64,
    centroid_offset_s: f64,
    values_by_group: Vec<Array2<Complex32>>,
    unweighted_values_by_group: Vec<Array2<Complex32>>,
    unweighted_counts: Array2<usize>,
    flags: Array2<bool>,
    sum_weights: Array2<f32>,
    has_unflagged: Array2<bool>,
}

struct ReadyTimeSlot {
    values_by_group: Vec<Array3<Complex32>>, // [bl, chan, corr]
    flags: Array3<bool>,
    weights: Array3<f32>,
    uvw: Array2<f64>,
    centroid_offsets_s: Vec<f64>,
    interval_s: Vec<f64>,
    exposure_s: Vec<f64>,
    received: usize,
}

#[expect(
    clippy::too_many_arguments,
    reason = "streams time-averaged chunks in chronological slot order"
)]
fn stream_averaged_batches(
    writer: &mut casa_ms::observation_io::Msv4Writer,
    obs: &dyn Observation,
    in_cat: &Catalogue,
    out_cat: &Arc<Catalogue>,
    plan: &PartitionPlan,
    selection: &ObservationSelection,
    keep_flags: bool,
    hanning: bool,
    collapse_scalar_weights: bool,
    ta: TimeAverageOptions,
    bin_map: &BTreeMap<(usize, usize), (usize, usize)>,
    expected_baselines: &[usize],
    batch_bytes: usize,
    chunk_times: usize,
) -> Result<usize, MsTransformError> {
    let n_groups = plan.read_groups.len();
    let n_bl = plan.kept_baselines.len();
    let n_chan = plan.chan_bins.len();
    let n_corr = plan.corr_indices.len();
    let out_corrs = &out_cat.partition(plan.out_pid).correlations;
    let mjd0 = MjdHighPrec::new(0.0, 0.0);

    let mut active: Vec<Option<ActiveSampleBin>> = (0..n_bl).map(|_| None).collect();
    let mut ready_slots: BTreeMap<usize, ReadyTimeSlot> = BTreeMap::new();
    let mut next_flush_slot = 0usize;
    let mut written_samples = 0usize;
    let mut in_t_cursor = 0usize;

    let max_time = 0.999 * ta.interval_seconds;
    let max_uvw_sq = if ta.max_uvw_distance > 0.0 {
        ta.max_uvw_distance.powi(2)
    } else {
        f64::INFINITY
    };

    let row_flags = RowFlags::new(keep_flags, false);

    lockstep::read(
        obs,
        plan.input_pid,
        &plan.read_groups,
        Roles::ALL,
        (batch_bytes, Some(chunk_times)),
        |batches| {
            let b0 = &batches[0];
            let in_b = b0.samples_per_time();
            let in_scans = b0.scan.expect("requested scan role");
            let in_uvw = b0.group.uvw.expect("requested uvw role").metres();
            let time_offsets = b0.time.offsets_s();
            let centroids = b0.timing.centroid.map(|c| c.offsets_s());

            for t in 0..b0.times() {
                let in_t = in_t_cursor;
                in_t_cursor += 1;
                let field = b0.field[t];
                let scan = in_scans[t];
                let time_s = time_offsets[t];
                let mjd_s = b0.time.seconds_since(t, mjd0);
                if !(selection.field_selected(field)
                    && selection.scan_selected(in_cat, scan)
                    && selection.scan_intent_selected(in_cat, plan.input_pid, scan)
                    && selection.time_selected(mjd_s))
                {
                    continue;
                }
                for (ob, &ib) in plan.kept_baselines.iter().enumerate() {
                    let s = t * in_b + ib;
                    if !sample_kept(
                        b0,
                        s,
                        &plan.sel_channels,
                        &plan.corr_indices,
                        selection,
                        row_flags,
                    ) {
                        continue;
                    }
                    let uvw_s = [in_uvw[[s, 0]], in_uvw[[s, 1]], in_uvw[[s, 2]]];
                    let starts_new = match &active[ob] {
                        None => true,
                        Some(prev) => bin_exceeded(
                            ActiveBinMeta {
                                bl_out: ob,
                                first_in_t: prev.first_in_t,
                                last_in_t: prev.last_in_t,
                                bin_start_time_s: prev.bin_start_time_s,
                                first_time_s: prev.first_time_s,
                                last_time_s: prev.last_time_s,
                                first_field: prev.first_field,
                                first_scan: prev.first_scan,
                                first_uvw: prev.first_uvw,
                                has_unflagged: prev.uvw_has_unflagged,
                            },
                            time_s,
                            field,
                            scan,
                            uvw_s,
                            max_time,
                            max_uvw_sq,
                            ta,
                        ),
                    };
                    if starts_new {
                        if let Some(prev) = active[ob].take() {
                            commit_bin(prev, ob, plan, n_groups, hanning, &mut ready_slots);
                        }
                        let (out_slot, last_in_t) = bin_map[&(ob, in_t)];
                        active[ob] = Some(ActiveSampleBin {
                            first_in_t: in_t,
                            last_in_t,
                            out_slot,
                            bin_start_time_s: time_s,
                            first_time_s: time_s,
                            last_time_s: time_s,
                            first_field: field,
                            first_scan: scan,
                            first_uvw: uvw_s,
                            uvw_avg: TimeUvwAverage::default(),
                            uvw_weight_sum: 0.0,
                            uvw_has_unflagged: false,
                            uvw_count: 0,
                            exposure: 0.0,
                            centroid_offset_s: 0.0,
                            values_by_group: vec![Array2::zeros((n_corr, n_chan)); n_groups],
                            unweighted_values_by_group: vec![
                                Array2::zeros((n_corr, n_chan));
                                n_groups
                            ],
                            unweighted_counts: Array2::zeros((n_corr, n_chan)),
                            flags: Array2::from_elem((n_corr, n_chan), true),
                            sum_weights: Array2::zeros((n_corr, n_chan)),
                            has_unflagged: Array2::from_elem((n_corr, n_chan), false),
                        });
                    }
                    let bin = active[ob].as_mut().expect("active bin");
                    accumulate_bin_sample(
                        bin, b0, batches, plan, t, s, uvw_s, centroids, n_groups, n_chan, n_corr,
                    );
                }
                for (ob, slot) in active.iter_mut().enumerate() {
                    if slot.as_ref().is_some_and(|bin| in_t >= bin.last_in_t)
                        && let Some(done) = slot.take()
                    {
                        commit_bin(done, ob, plan, n_groups, hanning, &mut ready_slots);
                    }
                }
                flush_ready_slots(
                    writer,
                    out_cat,
                    plan,
                    &mut ready_slots,
                    expected_baselines,
                    &mut next_flush_slot,
                    chunk_times,
                    collapse_scalar_weights,
                    &mut written_samples,
                )
                .map_err(|e| {
                    casa_observation::ObservationError::InvalidRequest {
                        reason: e.to_string(),
                    }
                })?;
            }
            Ok(())
        },
    )
    .map_err(map_obs_err)?;

    for (ob, maybe) in active.into_iter().enumerate() {
        if let Some(bin) = maybe {
            commit_bin(bin, ob, plan, n_groups, hanning, &mut ready_slots);
        }
    }
    flush_ready_slots(
        writer,
        out_cat,
        plan,
        &mut ready_slots,
        expected_baselines,
        &mut next_flush_slot,
        1,
        collapse_scalar_weights,
        &mut written_samples,
    )?;
    let _ = out_corrs;
    Ok(written_samples)
}

fn commit_bin(
    mut bin: ActiveSampleBin,
    bl_out: usize,
    plan: &PartitionPlan,
    n_groups: usize,
    hanning: bool,
    ready_slots: &mut BTreeMap<usize, ReadyTimeSlot>,
) {
    let n_bl = plan.kept_baselines.len();
    let n_chan = plan.chan_bins.len();
    let n_corr = plan.corr_indices.len();
    for p in 0..n_corr {
        for c in 0..n_chan {
            let sw = bin.sum_weights[[p, c]];
            let uc = bin.unweighted_counts[[p, c]];
            for dg in 0..n_groups {
                bin.values_by_group[dg][[p, c]] = if sw > 0.0 {
                    bin.values_by_group[dg][[p, c]] / sw
                } else if uc > 0 {
                    bin.unweighted_values_by_group[dg][[p, c]] / (uc as f32)
                } else {
                    Complex32::new(0.0, 0.0)
                };
            }
        }
    }
    if hanning {
        for values in bin.values_by_group.iter_mut().take(n_groups) {
            apply_hanning_values(values);
        }
        apply_hanning_flags_weights(&mut bin.flags, &mut bin.sum_weights);
    }
    let slot = ready_slots
        .entry(bin.out_slot)
        .or_insert_with(|| ReadyTimeSlot {
            values_by_group: vec![Array3::zeros((n_bl, n_chan, n_corr)); n_groups],
            flags: Array3::from_elem((n_bl, n_chan, n_corr), true),
            weights: Array3::from_elem((n_bl, n_chan, n_corr), f32::NAN),
            uvw: Array2::from_elem((n_bl, 3), f64::NAN),
            centroid_offsets_s: vec![f64::NAN; n_bl],
            interval_s: vec![f64::NAN; n_bl],
            exposure_s: vec![0.0; n_bl],
            received: 0,
        });
    for p in 0..n_corr {
        for c in 0..n_chan {
            slot.flags[[bl_out, c, p]] = bin.flags[[p, c]];
            slot.weights[[bl_out, c, p]] = bin.sum_weights[[p, c]];
            for dg in 0..n_groups {
                slot.values_by_group[dg][[bl_out, c, p]] = bin.values_by_group[dg][[p, c]];
            }
        }
    }
    let uvw_mean = bin.uvw_avg.mean();
    for (k, &val) in uvw_mean.iter().enumerate() {
        slot.uvw[[bl_out, k]] = val;
    }
    let norm = if bin.uvw_weight_sum == 0.0 {
        bin.uvw_count.max(1) as f64
    } else {
        bin.uvw_weight_sum
    };
    slot.interval_s[bl_out] = plan.out_grid.interval_s;
    slot.exposure_s[bl_out] = bin.exposure;
    slot.centroid_offsets_s[bl_out] = bin.first_time_s + bin.centroid_offset_s / norm;
    slot.received += 1;
}

#[expect(
    clippy::too_many_arguments,
    reason = "drains ready sequential time slots in bounded chunks"
)]
fn flush_ready_slots(
    writer: &mut casa_ms::observation_io::Msv4Writer,
    out_cat: &Arc<Catalogue>,
    plan: &PartitionPlan,
    ready_slots: &mut BTreeMap<usize, ReadyTimeSlot>,
    expected_baselines: &[usize],
    next_flush_slot: &mut usize,
    min_chunk_times: usize,
    collapse_scalar_weights: bool,
    written_samples: &mut usize,
) -> Result<(), MsTransformError> {
    let mut complete_count = 0usize;
    let mut cursor = *next_flush_slot;
    while cursor < expected_baselines.len() {
        let Some(slot) = ready_slots.get(&cursor) else {
            break;
        };
        if slot.received < expected_baselines[cursor] {
            break;
        }
        complete_count += 1;
        cursor += 1;
    }
    if complete_count < min_chunk_times {
        return Ok(());
    }
    let n_groups = plan.read_groups.len();
    let n_bl = plan.kept_baselines.len();
    let n_chan = plan.chan_bins.len();
    let n_corr = plan.corr_indices.len();
    let out_corrs = &out_cat.partition(plan.out_pid).correlations;
    let out_s = complete_count * n_bl;
    let mut times_s = Vec::with_capacity(complete_count);
    let mut field_per_time = Vec::with_capacity(complete_count);
    let mut scan_per_time = Vec::with_capacity(complete_count);
    let mut values_by_group = vec![Array3::zeros((out_s, n_chan, n_corr)); n_groups];
    let mut flags = Array3::from_elem((out_s, n_chan, n_corr), true);
    let mut weights = Array3::from_elem((out_s, n_chan, n_corr), f32::NAN);
    let mut uvw = Array2::from_elem((out_s, 3), f64::NAN);
    let mut centroid_offsets_s = vec![f64::NAN; out_s];
    let mut interval_s = vec![0.0; out_s];
    let mut exposure_s = vec![0.0; out_s];

    for t in 0..complete_count {
        let idx = *next_flush_slot;
        *next_flush_slot += 1;
        let slot = ready_slots.remove(&idx).expect("checked complete");
        times_s.push(plan.out_grid.times_s[idx]);
        field_per_time.push(plan.out_grid.field_per_time[idx]);
        scan_per_time.push(plan.out_grid.scan_per_time[idx]);
        for ob in 0..n_bl {
            let os = t * n_bl + ob;
            for k in 0..3 {
                uvw[[os, k]] = slot.uvw[[ob, k]];
            }
            centroid_offsets_s[os] = slot.centroid_offsets_s[ob];
            interval_s[os] = slot.interval_s[ob];
            exposure_s[os] = slot.exposure_s[ob];
            for c in 0..n_chan {
                for p in 0..n_corr {
                    flags[[os, c, p]] = slot.flags[[ob, c, p]];
                    weights[[os, c, p]] = slot.weights[[ob, c, p]];
                    for (dg, group_vals) in values_by_group.iter_mut().enumerate().take(n_groups) {
                        group_vals[[os, c, p]] = slot.values_by_group[dg][[ob, c, p]];
                    }
                }
            }
        }
    }

    *written_samples += write_chunk(
        writer,
        out_cat,
        plan.out_pid,
        &plan.out_groups,
        TransformedTimeChunk {
            times_s,
            field_per_time,
            scan_per_time,
            values_by_group,
            flags,
            weights,
            uvw,
            centroid_offsets_s,
            interval_s,
            exposure_s,
        },
        collapse_scalar_weights,
        out_corrs,
    )?;
    Ok(())
}

struct SpectrumCtx<'a> {
    in_vals: ndarray::ArrayView3<'a, Complex32>,
    in_flags: ndarray::ArrayView3<'a, bool>,
    in_weights: ndarray::ArrayView3<'a, f32>,
    sample: usize,
    sel_channels: &'a [usize],
    chan_bins: &'a [Vec<usize>],
    corr_indices: &'a [usize],
    continuum: Option<&'a ContinuumPartitionSpec>,
    hanning: bool,
    model_unit_weights: bool,
    regridding: bool,
}

fn process_sample_spectrum(
    ctx: &SpectrumCtx<'_>,
) -> (Array2<Complex32>, Array2<bool>, Array2<f32>) {
    let n_corr = ctx.corr_indices.len();
    let n_sel = ctx.sel_channels.len();
    let n_out = ctx.chan_bins.len();
    let mut sel_vals = Array2::zeros((n_corr, n_sel));
    let mut sel_flags = Array2::from_elem((n_corr, n_sel), false);
    let mut sel_wts = Array2::zeros((n_corr, n_sel));

    for (p, &corr) in ctx.corr_indices.iter().enumerate() {
        for (ci, &ch) in ctx.sel_channels.iter().enumerate() {
            sel_vals[[p, ci]] = ctx.in_vals[[ctx.sample, ch, corr]];
            let w = ctx.in_weights[[ctx.sample, ch, corr]];
            sel_flags[[p, ci]] = ctx.in_flags[[ctx.sample, ch, corr]]
                || !sel_vals[[p, ci]].is_finite()
                || !w.is_finite();
            sel_wts[[p, ci]] = if !w.is_finite() {
                0.0
            } else if ctx.model_unit_weights {
                1.0
            } else {
                w.max(0.0)
            };
        }
    }

    if let Some(cont) = ctx.continuum {
        apply_continuum(&mut sel_vals, &sel_flags, &sel_wts, cont);
    }

    // Channel averaging over contiguous selected positions
    let width = ctx.chan_bins[0].len();
    let (mut out_vals, mut out_flags, mut out_wts) = if width == 1 && n_sel == n_out {
        (sel_vals, sel_flags, sel_wts)
    } else {
        let mut out_vals = Array2::zeros((n_corr, n_out));
        let mut out_flags = Array2::from_elem((n_corr, n_out), false);
        let mut out_wts = Array2::zeros((n_corr, n_out));
        for p in 0..n_corr {
            let mut start = 0;
            for (b, bin) in ctx.chan_bins.iter().enumerate() {
                let stop = start + bin.len();
                let any_unflagged = (start..stop).any(|ci| !sel_flags[[p, ci]]);
                let mut sum = Complex32::new(0.0, 0.0);
                let mut sum_w = 0.0f32;
                let mut unweighted_sum = Complex32::new(0.0, 0.0);
                let mut unweighted_n = 0usize;
                for ci in start..stop {
                    let fl = sel_flags[[p, ci]];
                    if any_unflagged && fl {
                        continue;
                    }
                    let w = sel_wts[[p, ci]];
                    unweighted_sum += sel_vals[[p, ci]];
                    unweighted_n += 1;
                    if w > 0.0 {
                        sum += sel_vals[[p, ci]] * w;
                        sum_w += w;
                    }
                }
                out_flags[[p, b]] = !any_unflagged || (ctx.regridding && sum_w == 0.0);
                out_vals[[p, b]] = if sum_w > 0.0 {
                    sum / sum_w
                } else if unweighted_n > 0 && !ctx.regridding {
                    unweighted_sum / (unweighted_n as f32)
                } else {
                    Complex32::new(0.0, 0.0)
                };
                out_wts[[p, b]] = sum_w;
                start = stop;
            }
        }
        (out_vals, out_flags, out_wts)
    };

    if ctx.hanning {
        apply_hanning_values(&mut out_vals);
        apply_hanning_flags_weights(&mut out_flags, &mut out_wts);
    }

    (out_vals, out_flags, out_wts)
}

fn apply_hanning_values(vals: &mut Array2<Complex32>) {
    const COEFFS: [f32; 3] = [0.25, 0.5, 0.25];
    let (n_corr, n_out) = vals.dim();
    if n_out < 3 {
        return;
    }
    for p in 0..n_corr {
        let mut prev = vals[[p, 0]];
        for c in 1..(n_out - 1) {
            let cur = vals[[p, c]];
            let next = vals[[p, c + 1]];
            vals[[p, c]] = prev * COEFFS[0] + cur * COEFFS[1] + next * COEFFS[2];
            prev = cur;
        }
    }
}

fn apply_hanning_flags_weights(flags: &mut Array2<bool>, wts: &mut Array2<f32>) {
    const COEFFS: [f32; 3] = [0.25, 0.5, 0.25];
    let (n_corr, n_out) = flags.dim();
    if n_out == 0 {
        return;
    }
    for p in 0..n_corr {
        let mut prev_fl = flags[[p, 0]];
        let mut prev_wt = wts[[p, 0]];
        for c in 1..(n_out - 1) {
            let cur_fl = flags[[p, c]];
            let cur_wt = wts[[p, c]];
            let next_fl = flags[[p, c + 1]];
            let next_wt = wts[[p, c + 1]];
            // Keep the visibility mask independent of the noise spectrum.
            // CASA's plainSmoothSpectrum omits nonpositive weight terms.
            let mut variance = 0.0f32;
            for (w, coeff) in [prev_wt, cur_wt, next_wt].into_iter().zip(COEFFS) {
                if w > f32::MIN_POSITIVE {
                    variance += coeff * coeff / w;
                }
            }
            flags[[p, c]] = prev_fl || cur_fl || next_fl;
            wts[[p, c]] = if variance > f32::MIN_POSITIVE {
                variance.recip()
            } else {
                variance
            };
            prev_fl = cur_fl;
            prev_wt = cur_wt;
        }
        flags[[p, 0]] = true;
        flags[[p, n_out - 1]] = true;
    }
}

fn apply_continuum(
    vals: &mut Array2<Complex32>,
    flags: &Array2<bool>,
    wts: &Array2<f32>,
    cont: &ContinuumPartitionSpec,
) {
    let passes = std::num::NonZeroUsize::new(if cont.options.reweight {
        cont.options.iterations
    } else {
        1
    });
    for p in 0..vals.nrows() {
        let mut re_samples = Vec::with_capacity(cont.fit_mask.len());
        let mut im_vals = Vec::with_capacity(cont.fit_mask.len());
        for (ci, &inc) in cont.fit_mask.iter().enumerate() {
            let w = wts[[p, ci]];
            if inc && !flags[[p, ci]] && w.is_finite() && w > 0.0 {
                let v = vals[[p, ci]];
                re_samples.push((cont.norm_freqs[ci], f64::from(v.re), f64::from(w)));
                im_vals.push(v.im);
            }
        }
        let terms = re_samples.len().min(cont.options.order.saturating_add(1));
        let fit_fn = |rows: &[(f64, f64, f64)]| {
            passes
                .and_then(|n| {
                    fit_polynomial_row(rows.iter().copied(), terms, RowWeights::Reweighted(n))
                })
                .unwrap_or_default()
        };
        let re_coeff = fit_fn(&re_samples);
        for (s, im) in re_samples.iter_mut().zip(im_vals) {
            s.1 = f64::from(im);
        }
        let im_coeff = fit_fn(&re_samples);
        for (ci, &freq) in cont.norm_freqs.iter().enumerate() {
            let re = horner(&re_coeff, freq) as f32;
            let im = horner(&im_coeff, freq) as f32;
            vals[[p, ci]] = if cont.options.want_continuum {
                Complex32::new(re, im)
            } else {
                Complex32::new(vals[[p, ci]].re - re, vals[[p, ci]].im - im)
            };
        }
    }
}

fn horner(coeffs: &[f64], x: f64) -> f64 {
    coeffs.iter().rev().fold(0.0, |acc, &c| acc * x + c)
}

fn shared_at(shared: casa_observation::Shared<'_, f64>, time: usize, sample: usize) -> f64 {
    match shared {
        casa_observation::Shared::PerSample(a) => a[sample],
        casa_observation::Shared::PerTime(a) => a[time],
        casa_observation::Shared::Constant(v) => v,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "accumulates one sample across data groups into its active time bin"
)]
fn accumulate_bin_sample(
    bin: &mut ActiveSampleBin,
    b0: &casa_observation::VisibilityBatch<'_>,
    batches: &[casa_observation::VisibilityBatch<'_>],
    plan: &PartitionPlan,
    t: usize,
    s: usize,
    uvw_s: [f64; 3],
    centroids: Option<ndarray::ArrayView1<'_, f64>>,
    n_groups: usize,
    n_chan: usize,
    n_corr: usize,
) {
    let time_s = b0.time.offsets_s()[t];
    let in_flags = b0.group.flags.expect("requested flags role");
    let in_weights = b0.group.weights.expect("requested weights role");
    let interval_here = b0
        .timing
        .interval_s
        .map_or(plan.out_grid.interval_s, |v| shared_at(v, t, s));
    let exposure_here = b0
        .timing
        .exposure_s
        .map_or(interval_here, |v| shared_at(v, t, s));
    let centroid_here = centroids.map_or(time_s, |c| c[s]);

    let mut scalar_weight_sum = 0.0f64;
    let mut scalar_weight_count = 0usize;
    let mut row_all_flagged = true;
    for (dg, batch) in batches.iter().enumerate().take(n_groups) {
        let in_vals = batch.group.values.expect("requested values");
        let ctx = SpectrumCtx {
            in_vals,
            in_flags,
            in_weights,
            sample: s,
            sel_channels: &plan.sel_channels,
            chan_bins: &plan.chan_bins,
            corr_indices: &plan.corr_indices,
            continuum: plan.continuum.as_ref(),
            hanning: false,
            model_unit_weights: false,
            regridding: false,
        };
        let (vals_row, flags_row, wts_row) = process_sample_spectrum(&ctx);
        for p in 0..n_corr {
            for c in 0..n_chan {
                let fl = flags_row[[p, c]];
                let w = wts_row[[p, c]];
                let w_pos = if w.is_finite() && w > 0.0 { w } else { 0.0 };
                if dg == 0 {
                    if !fl {
                        row_all_flagged = false;
                        if !bin.has_unflagged[[p, c]] {
                            bin.has_unflagged[[p, c]] = true;
                            bin.flags[[p, c]] = false;
                            for dg_idx in 0..n_groups {
                                bin.values_by_group[dg_idx][[p, c]] = Complex32::new(0.0, 0.0);
                                bin.unweighted_values_by_group[dg_idx][[p, c]] =
                                    Complex32::new(0.0, 0.0);
                            }
                            bin.sum_weights[[p, c]] = 0.0;
                            bin.unweighted_counts[[p, c]] = 0;
                        }
                        bin.values_by_group[dg][[p, c]] += vals_row[[p, c]] * w_pos;
                        bin.unweighted_values_by_group[dg][[p, c]] += vals_row[[p, c]];
                        bin.unweighted_counts[[p, c]] += 1;
                        bin.sum_weights[[p, c]] += w_pos;
                        scalar_weight_sum += f64::from(w_pos);
                        scalar_weight_count += 1;
                    } else if !bin.has_unflagged[[p, c]] {
                        bin.values_by_group[dg][[p, c]] += vals_row[[p, c]] * w_pos;
                        bin.unweighted_values_by_group[dg][[p, c]] += vals_row[[p, c]];
                        bin.unweighted_counts[[p, c]] += 1;
                        bin.sum_weights[[p, c]] += w_pos;
                    }
                } else if !fl || !bin.has_unflagged[[p, c]] {
                    bin.values_by_group[dg][[p, c]] += vals_row[[p, c]] * w_pos;
                    bin.unweighted_values_by_group[dg][[p, c]] += vals_row[[p, c]];
                }
            }
        }
    }
    let scalar_w = if scalar_weight_count > 0 {
        scalar_weight_sum / scalar_weight_count as f64
    } else {
        1.0
    };
    if let Some((reset, eff_w)) = bin.uvw_avg.add(uvw_s, row_all_flagged, scalar_w) {
        if reset {
            bin.exposure = 0.0;
            bin.centroid_offset_s = 0.0;
            bin.uvw_weight_sum = 0.0;
            bin.uvw_has_unflagged = true;
            bin.uvw_count = 0;
            bin.first_time_s = time_s;
        }
        bin.uvw_count += 1;
        bin.uvw_weight_sum += eff_w;
        bin.exposure += exposure_here;
        bin.centroid_offset_s += (centroid_here - bin.first_time_s) * eff_w;
        bin.last_time_s = time_s;
    }
}
