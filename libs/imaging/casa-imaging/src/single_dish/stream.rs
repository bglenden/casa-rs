// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded observation batches, projected pointings, spectral resampling and gridding.
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use casa_coordinates::DirectionCoordinate;
use casa_core::measures::MeasuresProvider;
use casa_core::measures::epoch::MEpoch;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;
use casa_core::measures::views::EpochView;
use casa_imaging_runtime::{
    Demand, Reservation, admit,
    pass::{WORKER_STACK_BYTES, WorkerTeam},
};
use casa_imaging_singledish::{
    FlagMerge, Pointing, SpectrumBlock, TotalPowerGrid, weights_from_spectra,
};
use casa_ms::CubeSpecMode;
use casa_ms::derived::engine::MsCalEngine;
use casa_observation::{
    AccessRequest, AntennaId, BatchBuffers, CorrelationRequest, FieldId, FieldSelection, Grouping,
    Observation, PartitionId, ReadEvent, Roles, ScanId, TimeSelection, VisibilityBatch,
    WeightRequest, WindowId,
};
use ndarray::{ArrayView1, ArrayView2, ArrayView3};

use super::spectral::{
    ResampleTap, ResolvedSpectralAxis, StokesSelection, TimestampResampler, row_doppler_scale,
};
use super::{
    MovingSource, TotalPowerDataColumn, TotalPowerError, TotalPowerGridOptions, TotalPowerRequest,
    failure, pointing,
};
use crate::RunContext;

const BATCH_BYTES: usize = 4 << 20;
const EPOCH_PROBE_BATCH_BYTES: usize = 64 << 10;
// Only the beam estimator retains samples across batches. Admit the vector's
// next capacity before growing it, capped at 128 MiB (5,592,405 Pointings).
const MAX_SAMPLING_BYTES: usize = 128 << 20;
// Conservative upper bound on |d(doppler_scale)/dt| (s^-1) across Earth
// rotation, orbital motion, and moving-source direction change (~3 m/s^2,
// >60x above real TOPO->LSRK rate).
const MAX_DOPPLER_RATE_PER_S: f64 = 1.0e-8;
// Maximum time span (1 day) over which endpoint/midpoint Doppler bracketing
// is trusted to bypass per-timestamp evaluation on 1-channel batches.
const MAX_SINGLE_CHANNEL_FAST_SPAN_S: f64 = 86_400.0;

/// Per-observation selection slice streamed into a shared [`TotalPowerGrid`].
pub(super) struct ObservationSlice<'a> {
    pub partitions: &'a [PartitionId],
    pub fields: &'a [FieldId],
    pub antennas: &'a [AntennaId],
    pub scans: &'a [ScanId],
    pub window_channels: &'a BTreeMap<WindowId, Vec<usize>>,
    pub native_channels: Range<usize>,
}

/// Reusable streaming buffers, worker pool, and admitted raster sampling shared
/// across one or more sequentially opened observations.
pub(super) struct StreamContext {
    team: WorkerTeam,
    memory: Reservation,
    sampling: Vec<Pointing>,
    first_moving_pixel: Option<[f64; 2]>,
    date: Option<MEpoch>,
    values_buf: Vec<f32>,
    flags_buf: Vec<bool>,
    weights_buf: Vec<f32>,
    row_flags_buf: Vec<bool>,
    out_values_buf: Vec<f32>,
    out_flags_buf: Vec<bool>,
    out_weights_buf: Vec<f32>,
    out_weights_p1_buf: Vec<f32>,
    split_values_buf: Vec<f32>,
    split_flags_buf: Vec<bool>,
    split_weights_buf: Vec<f32>,
    extra_admitted_bytes: usize,
}

impl StreamContext {
    pub fn new(
        out_channels: usize,
        ny: usize,
        context: &RunContext,
    ) -> Result<Self, TotalPowerError> {
        let workers = context
            .policy
            .workers(&context.host)
            .min(out_channels.saturating_mul(ny).max(1));
        // Two traversal buffers, real values, flags, weights and row/pixel maps,
        // one bounded POINTING window and its input buffers. Pointing splines,
        // projected rows and retained sampling have separate reservations.
        let memory = admit(
            &context.host,
            &context.policy,
            &Demand {
                phase: "total-power streaming and worker team",
                memory: (8 * BATCH_BYTES
                    + 2 * (8 << 20)
                    + if workers > 1 {
                        workers * (WORKER_STACK_BYTES + 65536)
                    } else {
                        0
                    }) as u64,
            },
        )
        .map_err(failure)?;
        let team = WorkerTeam::new(workers).map_err(failure)?;
        Ok(Self {
            team,
            memory,
            sampling: Vec::new(),
            first_moving_pixel: None,
            date: None,
            values_buf: Vec::new(),
            flags_buf: Vec::new(),
            weights_buf: Vec::new(),
            row_flags_buf: Vec::new(),
            out_values_buf: Vec::new(),
            out_flags_buf: Vec::new(),
            out_weights_buf: Vec::new(),
            out_weights_p1_buf: Vec::new(),
            split_values_buf: Vec::new(),
            split_flags_buf: Vec::new(),
            split_weights_buf: Vec::new(),
            extra_admitted_bytes: 0,
        })
    }

    pub fn has_sampling(&self) -> bool {
        !self.sampling.is_empty()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn stream_observation(
        &mut self,
        observation: &dyn Observation,
        slice: &ObservationSlice<'_>,
        axis: &ResolvedSpectralAxis,
        direction: &DirectionCoordinate,
        moving_source: Option<MovingSource>,
        stokes: &StokesSelection,
        options: TotalPowerGridOptions,
        measures: &Arc<dyn MeasuresProvider>,
        grid: &mut TotalPowerGrid,
        collect_sampling: bool,
        context: &RunContext,
    ) -> Result<(), TotalPowerError> {
        let identity_fast = axis.is_identity_native && slice.window_channels.is_empty();
        let identity_map: Vec<Option<usize>> = if identity_fast {
            (0..axis.nchan()).map(Some).collect()
        } else {
            Vec::new()
        };
        let out_channel_map: Vec<Option<usize>> = if identity_fast {
            Vec::new()
        } else {
            (0..axis.nchan()).map(Some).collect()
        };
        let cal_engine = if identity_fast {
            None
        } else {
            Some(
                MsCalEngine::from_catalogue(observation.catalogue(), Arc::clone(measures))
                    .map_err(failure)?,
            )
        };
        let fields_sel = if slice.fields.is_empty() {
            FieldSelection::All
        } else {
            FieldSelection::Only(slice.fields.to_vec())
        };
        let filter_scans = !slice.scans.is_empty();

        for &partition in slice.partitions {
            let catalogue = observation.catalogue();
            let current = catalogue.partition(partition);
            let corr_map = stokes.correlation_map(&current.correlations)?;
            let Some(read_channels) = select_partition_channels(
                axis,
                current,
                slice.window_channels.get(&current.window),
                &slice.native_channels,
                identity_fast,
            ) else {
                continue;
            };
            let group_name = select_data_group(current, options.data_column)?;
            let access = AccessRequest {
                partitions: vec![partition],
                data_group: group_name.to_owned(),
                roles: Roles {
                    values: true,
                    flags: true,
                    weights: true,
                    uvw: false,
                    time_centroid: false,
                    interval: true,
                    exposure: false,
                    scan: filter_scans,
                },
                weights: WeightRequest::Stored,
                channels: read_channels,
                times: TimeSelection::All,
                fields: fields_sel.clone(),
                correlations: CorrelationRequest::ALL,
                grouping: Grouping::None,
                batch_bytes: BATCH_BYTES,
            };
            let obs_pos = MPosition::casa_array_reference(
                Some(&catalogue.observation(current.observation).telescope),
                catalogue.antennas.first().map(|a| &a.position),
                measures.as_ref(),
            );
            let channel_mask = slice
                .window_channels
                .get(&current.window)
                .map(|selected| build_channel_mask(current.frequencies_hz.len(), selected));

            let mut traversal = observation.bind_read(&access).map_err(failure)?;
            let mut buffers = BatchBuffers::default();
            while let Some(event) = traversal.next(&mut buffers).map_err(failure)? {
                if context.cancel.is_cancelled() {
                    return Err(failure("cancelled while gridding"));
                }
                let ReadEvent::Batch(batch) = event else {
                    continue;
                };
                if self.date.is_none() {
                    self.date = Some(batch.time.get(0));
                }
                let projection = pointing::pixels(
                    observation,
                    &batch,
                    direction,
                    options.pointing_direction,
                    measures,
                    slice.antennas,
                    slice.fields,
                    slice.scans,
                    moving_source,
                    &mut self.first_moving_pixel,
                    context,
                    &self.team,
                )?;
                let (pixels, pointings) = projection.value;
                if collect_sampling {
                    self.push_sampling(&pointings, context)?;
                }
                let dim = extract_batch_buffers(
                    &batch,
                    slice.scans,
                    channel_mask.as_deref(),
                    options.dopsf,
                    &self.team,
                    &mut self.values_buf,
                    &mut self.flags_buf,
                    &mut self.weights_buf,
                    &mut self.row_flags_buf,
                )?;
                if identity_fast {
                    self.grid_native_buffers(dim, &pixels, &identity_map, &corr_map, grid)?;
                } else {
                    let engine = cal_engine
                        .as_ref()
                        .expect("cal_engine built for regridding");
                    self.resample_and_grid_batch(
                        &batch,
                        dim,
                        current.frequency_frame,
                        &current.frequencies_hz,
                        &pixels,
                        axis,
                        stokes.flag_merge,
                        &corr_map,
                        &out_channel_map,
                        engine,
                        &obs_pos,
                        measures,
                        grid,
                        context,
                    )?;
                }
            }
        }
        Ok(())
    }

    pub fn finish(mut self) -> (Vec<Pointing>, Reservation, Option<MEpoch>) {
        self.memory
            .retain((self.sampling.capacity() * size_of::<Pointing>()) as u64);
        (self.sampling, self.memory, self.date)
    }

    fn push_sampling(
        &mut self,
        pointings: &[Pointing],
        context: &RunContext,
    ) -> Result<(), TotalPowerError> {
        let needed = self.sampling.len() + pointings.len();
        if needed > self.sampling.capacity() {
            let limit = MAX_SAMPLING_BYTES / size_of::<Pointing>();
            if needed > limit {
                return Err(failure("raster sampling exceeds its admitted memory"));
            }
            let capacity = needed.next_power_of_two().min(limit);
            let extra = admit(
                &context.host,
                &context.policy,
                &Demand {
                    phase: "total-power raster sampling growth",
                    memory: ((capacity - self.sampling.capacity()) * size_of::<Pointing>()) as u64,
                },
            )
            .map_err(failure)?;
            self.memory.join(extra);
            self.sampling.reserve_exact(capacity - self.sampling.len());
        }
        self.sampling.extend_from_slice(pointings);
        Ok(())
    }

    fn ensure_resample_buffers(
        &mut self,
        samples: usize,
        out_nchan: usize,
        correlations: usize,
        context: &RunContext,
    ) -> Result<(), TotalPowerError> {
        let out_elems = samples * out_nchan * correlations;
        let out_w_elems = samples * out_nchan;
        let needed_bytes = out_elems * (size_of::<f32>() + size_of::<bool>())
            + out_w_elems * 2 * size_of::<f32>()
            + if correlations == 2 {
                out_w_elems * (size_of::<f32>() * 2 + size_of::<bool>())
            } else {
                0
            };
        if needed_bytes > self.extra_admitted_bytes {
            let delta = needed_bytes - self.extra_admitted_bytes;
            let extra = admit(
                &context.host,
                &context.policy,
                &Demand {
                    phase: "total-power spectral resampling buffers",
                    memory: delta as u64,
                },
            )
            .map_err(failure)?;
            self.memory.join(extra);
            self.extra_admitted_bytes = needed_bytes;
        }
        self.out_values_buf.resize(out_elems, 0.0);
        self.out_flags_buf.resize(out_elems, true);
        self.out_weights_buf.resize(out_w_elems, 0.0);
        self.out_weights_p1_buf.resize(out_w_elems, 0.0);
        Ok(())
    }

    fn grid_native_buffers(
        &self,
        dim: (usize, usize, usize),
        pixels: &[Option<[f64; 2]>],
        channel_map: &[Option<usize>],
        corr_map: &[Option<usize>],
        grid: &mut TotalPowerGrid,
    ) -> Result<(), TotalPowerError> {
        let values_view = ArrayView3::from_shape(dim, &self.values_buf).map_err(failure)?;
        let flags_view = ArrayView3::from_shape(dim, &self.flags_buf).map_err(failure)?;
        let weights_view =
            ArrayView2::from_shape((dim.0, dim.1), &self.weights_buf).map_err(failure)?;
        grid.grid(
            &SpectrumBlock {
                pixels,
                values: values_view,
                flags: flags_view,
                row_flags: &self.row_flags_buf,
                weights: weights_view,
                channel_map,
                correlation_map: corr_map,
            },
            &self.team,
        )
        .map_err(failure)
    }

    #[allow(clippy::too_many_arguments)]
    fn resample_and_grid_batch(
        &mut self,
        batch: &VisibilityBatch<'_>,
        dim: (usize, usize, usize),
        source_frame: FrequencyRef,
        partition_freqs_hz: &[f64],
        pixels: &[Option<[f64; 2]>],
        axis: &ResolvedSpectralAxis,
        flag_merge: FlagMerge,
        corr_map: &[Option<usize>],
        out_channel_map: &[Option<usize>],
        engine: &MsCalEngine,
        obs_pos: &MPosition,
        measures: &Arc<dyn MeasuresProvider>,
        grid: &mut TotalPowerGrid,
        context: &RunContext,
    ) -> Result<(), TotalPowerError> {
        let slice_freqs = &partition_freqs_hz[batch.first_channel..batch.first_channel + dim.1];
        if dim.1 == 1
            && axis.nchan() == 1
            && !batch.time.is_empty()
            && is_single_channel_identity_batch(
                batch.time,
                batch.field,
                source_frame,
                slice_freqs[0],
                axis,
                engine,
                obs_pos,
                measures,
            )?
        {
            return self.grid_native_buffers(dim, pixels, out_channel_map, corr_map, grid);
        }
        self.resample_and_grid_batch_full(
            batch.time,
            batch.field,
            batch.samples_per_time(),
            dim,
            source_frame,
            slice_freqs,
            pixels,
            axis,
            flag_merge,
            corr_map,
            out_channel_map,
            engine,
            obs_pos,
            measures,
            grid,
            context,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn resample_and_grid_batch_full(
        &mut self,
        time: EpochView<'_>,
        fields: ArrayView1<'_, FieldId>,
        per_time: usize,
        dim: (usize, usize, usize),
        source_frame: FrequencyRef,
        slice_freqs: &[f64],
        pixels: &[Option<[f64; 2]>],
        axis: &ResolvedSpectralAxis,
        flag_merge: FlagMerge,
        corr_map: &[Option<usize>],
        out_channel_map: &[Option<usize>],
        engine: &MsCalEngine,
        obs_pos: &MPosition,
        measures: &Arc<dyn MeasuresProvider>,
        grid: &mut TotalPowerGrid,
        context: &RunContext,
    ) -> Result<(), TotalPowerError> {
        let (samples, in_nchan, correlations) = dim;
        let out_nchan = axis.nchan();
        self.ensure_resample_buffers(samples, out_nchan, correlations, context)?;

        let resamplers = compile_batch_resamplers(
            time,
            fields,
            source_frame,
            slice_freqs,
            axis,
            engine,
            obs_pos,
            measures,
        )?;

        let in_row_elems = in_nchan * correlations;
        let out_row_elems = out_nchan * correlations;
        let v_in = &self.values_buf;
        let f_in = &self.flags_buf;
        let w_in = &self.weights_buf;
        let rf_in = &self.row_flags_buf;

        let resample_row = |sample: usize,
                            v_dst: &mut [f32],
                            f_dst: &mut [bool],
                            w0_dst: &mut [f32],
                            w1_dst: &mut [f32]|
         -> bool {
            if rf_in[sample] || pixels[sample].is_none() {
                f_dst.fill(true);
                w0_dst.fill(0.0);
                w1_dst.fill(0.0);
                return false;
            }
            let resampler = &resamplers[sample / per_time];
            resample_spectrum(
                &v_in[sample * in_row_elems..(sample + 1) * in_row_elems],
                &f_in[sample * in_row_elems..(sample + 1) * in_row_elems],
                &w_in[sample * in_nchan..(sample + 1) * in_nchan],
                correlations,
                out_nchan,
                resampler,
                flag_merge,
                v_dst,
                f_dst,
                w0_dst,
                w1_dst,
            )
        };

        let mut need_pol_split = false;
        if self.team.workers() > 1 && samples >= 64 {
            let chunk_rows = samples.div_ceil(self.team.workers());
            let mut jobs: Vec<_> = self
                .out_values_buf
                .chunks_mut(chunk_rows * out_row_elems)
                .zip(self.out_flags_buf.chunks_mut(chunk_rows * out_row_elems))
                .zip(self.out_weights_buf.chunks_mut(chunk_rows * out_nchan))
                .zip(self.out_weights_p1_buf.chunks_mut(chunk_rows * out_nchan))
                .enumerate()
                .map(|(idx, (((v, f), w0), w1))| (idx * chunk_rows, v, f, w0, w1, false))
                .collect();
            self.team
                .for_each_mut(&mut jobs, |_, (base, v_c, f_c, w0_c, w1_c, split)| {
                    let rows = w0_c.len() / out_nchan;
                    for local in 0..rows {
                        let row_split = resample_row(
                            *base + local,
                            &mut v_c[local * out_row_elems..(local + 1) * out_row_elems],
                            &mut f_c[local * out_row_elems..(local + 1) * out_row_elems],
                            &mut w0_c[local * out_nchan..(local + 1) * out_nchan],
                            &mut w1_c[local * out_nchan..(local + 1) * out_nchan],
                        );
                        *split |= row_split;
                    }
                    Ok::<_, TotalPowerError>(())
                })?;
            need_pol_split = jobs.iter().any(|j| j.5);
        } else {
            for sample in 0..samples {
                let row_split = resample_row(
                    sample,
                    &mut self.out_values_buf[sample * out_row_elems..(sample + 1) * out_row_elems],
                    &mut self.out_flags_buf[sample * out_row_elems..(sample + 1) * out_row_elems],
                    &mut self.out_weights_buf[sample * out_nchan..(sample + 1) * out_nchan],
                    &mut self.out_weights_p1_buf[sample * out_nchan..(sample + 1) * out_nchan],
                );
                need_pol_split |= row_split;
            }
        }

        if !need_pol_split || correlations == 1 {
            let values_view =
                ArrayView3::from_shape((samples, out_nchan, correlations), &self.out_values_buf)
                    .map_err(failure)?;
            let flags_view =
                ArrayView3::from_shape((samples, out_nchan, correlations), &self.out_flags_buf)
                    .map_err(failure)?;
            let weights_view = ArrayView2::from_shape((samples, out_nchan), &self.out_weights_buf)
                .map_err(failure)?;
            grid.grid(
                &SpectrumBlock {
                    pixels,
                    values: values_view,
                    flags: flags_view,
                    row_flags: &self.row_flags_buf,
                    weights: weights_view,
                    channel_map: out_channel_map,
                    correlation_map: corr_map,
                },
                &self.team,
            )
            .map_err(failure)?;
        } else {
            // PerCorrelation mode where pol 0 and pol 1 accumulated differing
            // per-channel weights: emit two 1-correlation blocks so each hand
            // carries its exact accumulated weight.
            let single_elems = samples * out_nchan;
            self.split_values_buf.resize(single_elems, 0.0);
            self.split_flags_buf.resize(single_elems, true);
            self.split_weights_buf.resize(single_elems, 0.0);
            for (pol, &mapped_plane) in corr_map.iter().enumerate() {
                if mapped_plane.is_none() {
                    continue;
                }
                let src_w = if pol == 0 {
                    &self.out_weights_buf
                } else {
                    &self.out_weights_p1_buf
                };
                for (idx, &w) in src_w.iter().enumerate().take(single_elems) {
                    self.split_values_buf[idx] = self.out_values_buf[idx * 2 + pol];
                    self.split_flags_buf[idx] = self.out_flags_buf[idx * 2 + pol];
                    self.split_weights_buf[idx] = w;
                }
                let values_view =
                    ArrayView3::from_shape((samples, out_nchan, 1), &self.split_values_buf)
                        .map_err(failure)?;
                let flags_view =
                    ArrayView3::from_shape((samples, out_nchan, 1), &self.split_flags_buf)
                        .map_err(failure)?;
                let weights_view =
                    ArrayView2::from_shape((samples, out_nchan), &self.split_weights_buf)
                        .map_err(failure)?;
                let single_map = [mapped_plane];
                grid.grid(
                    &SpectrumBlock {
                        pixels,
                        values: values_view,
                        flags: flags_view,
                        row_flags: &self.row_flags_buf,
                        weights: weights_view,
                        channel_map: out_channel_map,
                        correlation_map: &single_map,
                    },
                    &self.team,
                )
                .map_err(failure)?;
            }
        }
        Ok(())
    }
}

fn select_data_group(
    partition: &casa_observation::PartitionEntry,
    column: TotalPowerDataColumn,
) -> Result<&str, TotalPowerError> {
    let candidates: &[&str] = match column {
        TotalPowerDataColumn::Auto => &["corrected", "float", "base"],
        TotalPowerDataColumn::Observed => &["float", "base"],
        TotalPowerDataColumn::CorrectedStrict => &["corrected"],
        TotalPowerDataColumn::ModelStrict => &["model"],
    };
    candidates
        .iter()
        .find_map(|name| partition.data_group(name).map(|(_, g)| g.name.as_str()))
        .ok_or_else(|| match column {
            TotalPowerDataColumn::CorrectedStrict => {
                failure("requested visibility column CORRECTED_DATA does not exist")
            }
            TotalPowerDataColumn::ModelStrict => {
                failure("requested visibility column MODEL_DATA does not exist")
            }
            _ => failure("no total-power data group"),
        })
}

/// Convenience wrapper for single-observation gridding.
#[allow(clippy::too_many_arguments)]
pub(super) fn grid(
    observation: &dyn Observation,
    request: &TotalPowerRequest,
    axis: &ResolvedSpectralAxis,
    options: TotalPowerGridOptions,
    context: &RunContext,
    partitions: &[PartitionId],
    measures: &Arc<dyn MeasuresProvider>,
    grid: &mut TotalPowerGrid,
) -> Result<(Vec<Pointing>, Reservation, Option<MEpoch>), TotalPowerError> {
    let mut streamer = StreamContext::new(axis.nchan(), request.size[1], context)?;
    let slice = ObservationSlice {
        partitions,
        fields: &request.fields,
        antennas: &request.antennas,
        scans: &request.scans,
        window_channels: &request.window_channels,
        native_channels: request.channels.clone(),
    };
    streamer.stream_observation(
        observation,
        &slice,
        axis,
        &request.direction,
        request.moving_source,
        &request.stokes,
        options,
        measures,
        grid,
        true,
        context,
    )?;
    Ok(streamer.finish())
}

/// Read the earliest selected timestamp across `partitions` with bounded admission.
pub(super) fn earliest_selected_epoch(
    observation: &dyn Observation,
    partitions: &[PartitionId],
    selected_fields: &[FieldId],
    selected_antennas: &[AntennaId],
    selected_scans: &[ScanId],
    context: &RunContext,
) -> Result<Option<MEpoch>, TotalPowerError> {
    let _admit = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power anchor epoch probe",
            memory: (4 * EPOCH_PROBE_BATCH_BYTES) as u64,
        },
    )
    .map_err(failure)?;
    let fields_sel = if selected_fields.is_empty() {
        FieldSelection::All
    } else {
        FieldSelection::Only(selected_fields.to_vec())
    };
    let filter_scans = !selected_scans.is_empty();
    let mut earliest: Option<(f64, MEpoch)> = None;

    for &partition in partitions {
        let entry = observation.catalogue().partition(partition);
        let group = ["corrected", "float", "base"]
            .into_iter()
            .find_map(|name| entry.data_group(name).map(|(_, group)| group))
            .ok_or_else(|| failure("no total-power data group"))?;
        let access = AccessRequest {
            partitions: vec![partition],
            data_group: group.name.clone(),
            roles: Roles {
                values: false,
                flags: false,
                weights: false,
                uvw: false,
                time_centroid: false,
                interval: false,
                exposure: false,
                scan: filter_scans,
            },
            weights: WeightRequest::Stored,
            channels: 0..1,
            times: TimeSelection::All,
            fields: fields_sel.clone(),
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: EPOCH_PROBE_BATCH_BYTES,
        };
        let mut traversal = observation.bind_read(&access).map_err(failure)?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers).map_err(failure)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            let has_selected_auto = batch.baselines.iter().any(|b| {
                b.is_auto()
                    && (selected_antennas.is_empty() || selected_antennas.contains(&b.antenna1))
            });
            if !has_selected_auto {
                break;
            }
            let mut found_in_partition = false;
            for t in 0..batch.time.len() {
                if !selected_fields.is_empty() && !selected_fields.contains(&batch.field[t]) {
                    continue;
                }
                if filter_scans
                    && let Some(scans) = batch.scan
                    && !selected_scans.contains(&scans[t])
                {
                    continue;
                }
                let epoch = batch.time.get(t);
                let mjd_s = epoch.value().as_mjd() * 86_400.0;
                if earliest.as_ref().is_none_or(|(best, _)| mjd_s < *best) {
                    earliest = Some((mjd_s, epoch));
                }
                found_in_partition = true;
                break;
            }
            if found_in_partition {
                break;
            }
        }
    }
    Ok(earliest.map(|(_, epoch)| epoch))
}

fn select_partition_channels(
    axis: &ResolvedSpectralAxis,
    entry: &casa_observation::PartitionEntry,
    selected_indices: Option<&Vec<usize>>,
    native_channels: &Range<usize>,
    identity_fast: bool,
) -> Option<Range<usize>> {
    if identity_fast {
        let range = axis
            .native_channel_range
            .clone()
            .unwrap_or_else(|| native_channels.clone());
        return (!range.is_empty()).then_some(range);
    }
    let mut range = axis.partition_channel_range(entry)?;
    if let Some(selected) = selected_indices
        && let (Some(&lo), Some(&hi)) = (selected.first(), selected.last())
    {
        range.start = range.start.max(lo);
        range.end = range.end.min(hi + 1);
    }
    (range.start < range.end).then_some(range)
}

fn build_channel_mask(nchan: usize, selected: &[usize]) -> Vec<bool> {
    let mut mask = vec![false; nchan];
    for &ch in selected {
        if let Some(slot) = mask.get_mut(ch) {
            *slot = true;
        }
    }
    mask
}

/// Resample one spectrum into `(v_dst, f_dst, w0_dst, w1_dst)` by collapsing all
/// fine-grid taps targeting each output channel. Returns `true` if `correlations == 2`
/// and `PerCorrelation` produced differing pol0/pol1 weights on any output channel.
#[allow(clippy::too_many_arguments)]
fn resample_spectrum(
    v_src: &[f32],
    f_src: &[bool],
    w_src: &[f32],
    correlations: usize,
    out_nchan: usize,
    resampler: &TimestampResampler,
    flag_merge: FlagMerge,
    v_dst: &mut [f32],
    f_dst: &mut [bool],
    w0_dst: &mut [f32],
    w1_dst: &mut [f32],
) -> bool {
    let mut sum_wv0 = vec![0.0_f64; out_nchan];
    let mut sum_w0 = vec![0.0_f64; out_nchan];
    let mut sum_wv1 = if correlations == 2 {
        vec![0.0_f64; out_nchan]
    } else {
        Vec::new()
    };
    let mut sum_w1 = if correlations == 2 {
        vec![0.0_f64; out_nchan]
    } else {
        Vec::new()
    };

    let any_flagged = |ch: usize| -> bool {
        if correlations == 1 {
            f_src[ch]
        } else {
            f_src[ch * 2] || f_src[ch * 2 + 1]
        }
    };

    let or_pol_flags = !resampler.bypassed_interp || flag_merge == FlagMerge::AnyCorrelation;
    for &tap in &resampler.taps {
        match tap {
            ResampleTap::Single { out_ch, src } => {
                let w = f64::from(w_src[src]);
                if w.is_nan() || w <= 0.0 {
                    continue;
                }
                if correlations == 1 {
                    if !f_src[src] {
                        sum_wv0[out_ch] += w * f64::from(v_src[src]);
                        sum_w0[out_ch] += w;
                    }
                } else if or_pol_flags {
                    if !any_flagged(src) {
                        sum_wv0[out_ch] += w * f64::from(v_src[src * 2]);
                        sum_w0[out_ch] += w;
                        sum_wv1[out_ch] += w * f64::from(v_src[src * 2 + 1]);
                        sum_w1[out_ch] += w;
                    }
                } else {
                    if !f_src[src * 2] {
                        sum_wv0[out_ch] += w * f64::from(v_src[src * 2]);
                        sum_w0[out_ch] += w;
                    }
                    if !f_src[src * 2 + 1] {
                        sum_wv1[out_ch] += w * f64::from(v_src[src * 2 + 1]);
                        sum_w1[out_ch] += w;
                    }
                }
            }
            ResampleTap::Linear {
                out_ch,
                left,
                right,
                right_factor,
            } => {
                if any_flagged(left) || any_flagged(right) {
                    continue;
                }
                let rf = f64::from(right_factor);
                let lf = 1.0 - rf;
                let w = lf * f64::from(w_src[left]) + rf * f64::from(w_src[right]);
                if w.is_nan() || w <= 0.0 {
                    continue;
                }
                if correlations == 1 {
                    let v = lf * f64::from(v_src[left]) + rf * f64::from(v_src[right]);
                    sum_wv0[out_ch] += w * v;
                    sum_w0[out_ch] += w;
                } else {
                    let v0 = lf * f64::from(v_src[left * 2]) + rf * f64::from(v_src[right * 2]);
                    let v1 =
                        lf * f64::from(v_src[left * 2 + 1]) + rf * f64::from(v_src[right * 2 + 1]);
                    sum_wv0[out_ch] += w * v0;
                    sum_w0[out_ch] += w;
                    sum_wv1[out_ch] += w * v1;
                    sum_w1[out_ch] += w;
                }
            }
            ResampleTap::Cubic {
                out_ch,
                indices,
                weights,
                left,
                right,
                right_factor,
            } => {
                let all_ok = indices.iter().all(|&i| !any_flagged(i));
                let (w, v0, v1) = if all_ok {
                    let mut w = 0.0_f64;
                    let mut v0 = 0.0_f64;
                    let mut v1 = 0.0_f64;
                    for (&idx, &coeff) in indices.iter().zip(&weights) {
                        let c = f64::from(coeff);
                        w += c * f64::from(w_src[idx]);
                        if correlations == 1 {
                            v0 += c * f64::from(v_src[idx]);
                        } else {
                            v0 += c * f64::from(v_src[idx * 2]);
                            v1 += c * f64::from(v_src[idx * 2 + 1]);
                        }
                    }
                    (w, v0, v1)
                } else if !any_flagged(left) && !any_flagged(right) {
                    let rf = f64::from(right_factor);
                    let lf = 1.0 - rf;
                    let w = lf * f64::from(w_src[left]) + rf * f64::from(w_src[right]);
                    if correlations == 1 {
                        (
                            w,
                            lf * f64::from(v_src[left]) + rf * f64::from(v_src[right]),
                            0.0,
                        )
                    } else {
                        (
                            w,
                            lf * f64::from(v_src[left * 2]) + rf * f64::from(v_src[right * 2]),
                            lf * f64::from(v_src[left * 2 + 1])
                                + rf * f64::from(v_src[right * 2 + 1]),
                        )
                    }
                } else {
                    continue;
                };
                if w.is_nan() || w <= 0.0 {
                    continue;
                }
                sum_wv0[out_ch] += w * v0;
                sum_w0[out_ch] += w;
                if correlations == 2 {
                    sum_wv1[out_ch] += w * v1;
                    sum_w1[out_ch] += w;
                }
            }
        }
    }

    let mut need_split = false;
    if correlations == 1 {
        for ch in 0..out_nchan {
            if sum_w0[ch] > 0.0 {
                v_dst[ch] = (sum_wv0[ch] / sum_w0[ch]) as f32;
                w0_dst[ch] = sum_w0[ch] as f32;
                f_dst[ch] = false;
            } else {
                v_dst[ch] = 0.0;
                w0_dst[ch] = 0.0;
                f_dst[ch] = true;
            }
            w1_dst[ch] = 0.0;
        }
    } else {
        for ch in 0..out_nchan {
            let w0 = sum_w0[ch] as f32;
            let w1 = sum_w1[ch] as f32;
            let ok0 = sum_w0[ch] > 0.0;
            let ok1 = sum_w1[ch] > 0.0;
            v_dst[ch * 2] = if ok0 {
                (sum_wv0[ch] / sum_w0[ch]) as f32
            } else {
                0.0
            };
            v_dst[ch * 2 + 1] = if ok1 {
                (sum_wv1[ch] / sum_w1[ch]) as f32
            } else {
                0.0
            };
            f_dst[ch * 2] = !ok0;
            f_dst[ch * 2 + 1] = !ok1;
            w0_dst[ch] = if ok0 { w0 } else { w1 };
            w1_dst[ch] = w1;
            if ok0 && ok1 && w0.to_bits() != w1.to_bits() {
                need_split = true;
            }
        }
    }
    need_split
}

#[inline]
fn combine_stokes_weight(w0: f32, w1: f32) -> f32 {
    let denominator = w0 + w1;
    if denominator.abs() < f32::MIN_POSITIVE {
        0.0
    } else {
        4.0 * (w0 * w1) / denominator
    }
}

/// Fused single-pass extraction of real values, validity flags, combined
/// Stokes I weights and auto-correlation/scan row flags into caller-owned buffers.
#[allow(clippy::too_many_arguments)]
fn extract_batch_buffers(
    batch: &VisibilityBatch<'_>,
    selected_scans: &[ScanId],
    channel_mask: Option<&[bool]>,
    dopsf: bool,
    team: &WorkerTeam,
    values_out: &mut Vec<f32>,
    flags_out: &mut Vec<bool>,
    weights_out: &mut Vec<f32>,
    row_flags_out: &mut Vec<bool>,
) -> Result<(usize, usize, usize), TotalPowerError> {
    let values = batch
        .group
        .values
        .ok_or_else(|| failure("missing values"))?;
    let raw_weights = batch
        .group
        .weights
        .ok_or_else(|| failure("missing weights"))?;
    let raw_flags = batch.group.flags;
    let dim @ (samples, channels, correlations) = values.dim();
    if correlations != 1 && correlations != 2 {
        weights_from_spectra(raw_weights).map_err(failure)?;
    }
    let total = samples * channels * correlations;
    values_out.resize(total, 0.0);
    flags_out.resize(total, false);
    weights_out.resize(samples * channels, 0.0);
    row_flags_out.resize(samples, false);

    let per_time = batch.samples_per_time();
    let baselines = batch.baselines;
    let batch_scans = batch.scan;
    let first_ch = batch.first_channel;
    let v_slice = values.as_slice();
    let f_slice = raw_flags.as_ref().and_then(|f| f.as_slice());
    let w_slice = raw_weights.as_slice();
    let w_strides = raw_weights.strides();
    let row_elems = channels * correlations;

    let fill_row = |sample: usize,
                    v_dst: &mut [f32],
                    f_dst: &mut [bool],
                    w_dst: &mut [f32],
                    rf_dst: &mut bool| {
        let scan_excluded = !selected_scans.is_empty()
            && batch_scans.is_some_and(|scans| !selected_scans.contains(&scans[sample / per_time]));
        *rf_dst = !baselines[sample % per_time].is_auto() || scan_excluded;
        let row_off = sample * row_elems;
        if let (Some(vs), Some(fs), Some(ws)) = (v_slice, f_slice, w_slice) {
            let v_src = &vs[row_off..row_off + row_elems];
            let f_src = &fs[row_off..row_off + row_elems];
            let w_src = &ws[row_off..row_off + row_elems];
            if correlations == 1 {
                for ch in 0..channels {
                    let masked = channel_mask.is_some_and(|m| !m[first_ch + ch]);
                    let v = v_src[ch];
                    let w = w_src[ch];
                    v_dst[ch] = if dopsf { 1.0 } else { v.re };
                    f_dst[ch] = masked || f_src[ch] || (!dopsf && !v.is_finite()) || !w.is_finite();
                    w_dst[ch] = w;
                }
            } else {
                for (ch, w_slot) in w_dst.iter_mut().enumerate().take(channels) {
                    let masked = channel_mask.is_some_and(|m| !m[first_ch + ch]);
                    let i0 = ch * 2;
                    let i1 = i0 + 1;
                    let (v0, v1) = (v_src[i0], v_src[i1]);
                    let (w0, w1) = (w_src[i0], w_src[i1]);
                    v_dst[i0] = if dopsf { 1.0 } else { v0.re };
                    v_dst[i1] = if dopsf { 1.0 } else { v1.re };
                    f_dst[i0] =
                        masked || f_src[i0] || (!dopsf && !v0.is_finite()) || !w0.is_finite();
                    f_dst[i1] =
                        masked || f_src[i1] || (!dopsf && !v1.is_finite()) || !w1.is_finite();
                    *w_slot = combine_stokes_weight(w0, w1);
                }
            }
            return;
        }
        if let (Some(vs), Some(fs)) = (v_slice, f_slice)
            && w_strides[1] == 0
            && w_strides[2] == 1
        {
            let v_src = &vs[row_off..row_off + row_elems];
            let f_src = &fs[row_off..row_off + row_elems];
            if correlations == 1 {
                let w = raw_weights[[sample, 0, 0]];
                let w_bad = !w.is_finite();
                for ch in 0..channels {
                    let masked = channel_mask.is_some_and(|m| !m[first_ch + ch]);
                    let v = v_src[ch];
                    v_dst[ch] = if dopsf { 1.0 } else { v.re };
                    f_dst[ch] = masked || f_src[ch] || (!dopsf && !v.is_finite()) || w_bad;
                    w_dst[ch] = w;
                }
            } else {
                let (w0, w1) = (raw_weights[[sample, 0, 0]], raw_weights[[sample, 0, 1]]);
                let (w0_bad, w1_bad) = (!w0.is_finite(), !w1.is_finite());
                let combined_w = combine_stokes_weight(w0, w1);
                for (ch, w_slot) in w_dst.iter_mut().enumerate().take(channels) {
                    let masked = channel_mask.is_some_and(|m| !m[first_ch + ch]);
                    let i0 = ch * 2;
                    let i1 = i0 + 1;
                    let (v0, v1) = (v_src[i0], v_src[i1]);
                    v_dst[i0] = if dopsf { 1.0 } else { v0.re };
                    v_dst[i1] = if dopsf { 1.0 } else { v1.re };
                    f_dst[i0] = masked || f_src[i0] || (!dopsf && !v0.is_finite()) || w0_bad;
                    f_dst[i1] = masked || f_src[i1] || (!dopsf && !v1.is_finite()) || w1_bad;
                    *w_slot = combined_w;
                }
            }
            return;
        }
        for (ch, w_slot) in w_dst.iter_mut().enumerate() {
            let masked = channel_mask.is_some_and(|m| !m[first_ch + ch]);
            if correlations == 1 {
                let v = values[[sample, ch, 0]];
                let w = raw_weights[[sample, ch, 0]];
                let f = raw_flags.is_some_and(|flags| flags[[sample, ch, 0]]);
                v_dst[ch] = if dopsf { 1.0 } else { v.re };
                f_dst[ch] = masked || f || (!dopsf && !v.is_finite()) || !w.is_finite();
                *w_slot = w;
            } else {
                let i0 = ch * 2;
                let i1 = i0 + 1;
                let (v0, v1) = (values[[sample, ch, 0]], values[[sample, ch, 1]]);
                let (w0, w1) = (raw_weights[[sample, ch, 0]], raw_weights[[sample, ch, 1]]);
                let f0 = raw_flags.is_some_and(|flags| flags[[sample, ch, 0]]);
                let f1 = raw_flags.is_some_and(|flags| flags[[sample, ch, 1]]);
                v_dst[i0] = if dopsf { 1.0 } else { v0.re };
                v_dst[i1] = if dopsf { 1.0 } else { v1.re };
                f_dst[i0] = masked || f0 || (!dopsf && !v0.is_finite()) || !w0.is_finite();
                f_dst[i1] = masked || f1 || (!dopsf && !v1.is_finite()) || !w1.is_finite();
                *w_slot = combine_stokes_weight(w0, w1);
            }
        }
    };

    if team.workers() > 1 && samples >= 64 && row_elems > 0 {
        let chunk_rows = samples.div_ceil(team.workers());
        let mut jobs: Vec<_> = values_out
            .chunks_mut(chunk_rows * row_elems)
            .zip(flags_out.chunks_mut(chunk_rows * row_elems))
            .zip(weights_out.chunks_mut(chunk_rows * channels))
            .zip(row_flags_out.chunks_mut(chunk_rows))
            .enumerate()
            .map(|(idx, (((v, f), w), rf))| (idx * chunk_rows, v, f, w, rf))
            .collect();
        team.for_each_mut(&mut jobs, |_, (base, v_c, f_c, w_c, rf_c)| {
            for (local, rf_slot) in rf_c.iter_mut().enumerate() {
                fill_row(
                    *base + local,
                    &mut v_c[local * row_elems..(local + 1) * row_elems],
                    &mut f_c[local * row_elems..(local + 1) * row_elems],
                    &mut w_c[local * channels..(local + 1) * channels],
                    rf_slot,
                );
            }
            Ok::<_, TotalPowerError>(())
        })?;
    } else {
        for (sample, rf_slot) in row_flags_out.iter_mut().enumerate() {
            fill_row(
                sample,
                &mut values_out[sample * row_elems..(sample + 1) * row_elems],
                &mut flags_out[sample * row_elems..(sample + 1) * row_elems],
                &mut weights_out[sample * channels..(sample + 1) * channels],
                rf_slot,
            );
        }
    }
    Ok(dim)
}

/// Returns `true` when every timestamp in a 1-input-channel -> 1-output-channel
/// batch is guaranteed to compile to the exact 1:1 identity tap (`0 -> 0`,
/// `bypassed_interp = true`), allowing direct gridding without per-timestamp
/// Doppler evaluation, `TimestampResampler` allocation, or buffer copies.
#[allow(clippy::too_many_arguments)]
fn is_single_channel_identity_batch(
    time: EpochView<'_>,
    fields: ArrayView1<'_, FieldId>,
    source_frame: FrequencyRef,
    freq_hz: f64,
    axis: &ResolvedSpectralAxis,
    engine: &MsCalEngine,
    obs_pos: &MPosition,
    measures: &Arc<dyn MeasuresProvider>,
) -> Result<bool, TotalPowerError> {
    let centre = axis.gridding_centres_hz[0];
    let half = axis.gridding_widths_hz[0] * 0.5;
    if !freq_hz.is_finite() || !centre.is_finite() || !half.is_finite() || half < 0.0 {
        return Ok(false);
    }
    if axis.specmode == CubeSpecMode::Cubedata
        || source_frame == FrequencyRef::LSRK
        || source_frame == FrequencyRef::REST
    {
        return Ok((freq_hz - centre).abs() <= half);
    }
    let n_times = time.len();
    if n_times == 0 || fields.len() != n_times {
        return Ok(false);
    }
    let field = fields[0];
    if !fields.iter().all(|&f| f == field) {
        return Ok(false);
    }
    let offsets = time.offsets_s();
    let (mut min_idx, mut max_idx) = (0usize, 0usize);
    let (mut min_t, mut max_t) = (offsets[0], offsets[0]);
    if !min_t.is_finite() {
        return Ok(false);
    }
    for (idx, &t) in offsets.iter().enumerate().skip(1) {
        if !t.is_finite() {
            return Ok(false);
        }
        if t < min_t {
            min_t = t;
            min_idx = idx;
        }
        if t > max_t {
            max_t = t;
            max_idx = idx;
        }
    }
    let span_s = max_t - min_t;
    if !span_s.is_finite() || span_s > MAX_SINGLE_CHANNEL_FAST_SPAN_S {
        return Ok(false);
    }
    let eval = |idx: usize| -> Result<f64, TotalPowerError> {
        let epoch = time.get(idx);
        row_doppler_scale(
            source_frame,
            axis.specmode,
            &epoch,
            field,
            engine,
            obs_pos,
            measures,
        )
    };
    let s_min = eval(min_idx)?;
    if !s_min.is_finite() {
        return Ok(false);
    }
    if span_s == 0.0 {
        return Ok((freq_hz * s_min - centre).abs() <= half);
    }
    let s_mid = eval(n_times / 2)?;
    let s_max = eval(max_idx)?;
    if !s_mid.is_finite() || !s_max.is_finite() {
        return Ok(false);
    }
    let s_lo = s_min.min(s_mid).min(s_max);
    let s_hi = s_min.max(s_mid).max(s_max);
    let max_offset = (freq_hz * s_lo - centre)
        .abs()
        .max((freq_hz * s_hi - centre).abs());
    let margin_scale = (s_hi - s_lo) + 0.5 * span_s * MAX_DOPPLER_RATE_PER_S + 1.0e-6;
    Ok(max_offset + freq_hz.abs() * margin_scale <= half)
}

#[allow(clippy::too_many_arguments)]
fn compile_batch_resamplers(
    time: EpochView<'_>,
    fields: ArrayView1<'_, FieldId>,
    source_frame: FrequencyRef,
    slice_freqs: &[f64],
    axis: &ResolvedSpectralAxis,
    engine: &MsCalEngine,
    obs_pos: &MPosition,
    measures: &Arc<dyn MeasuresProvider>,
) -> Result<Vec<Arc<TimestampResampler>>, TotalPowerError> {
    let n_times = time.len();
    let mut resamplers: Vec<Arc<TimestampResampler>> = Vec::with_capacity(n_times);
    let mut last_scale = f64::NAN;
    let mut last_resampler: Option<Arc<TimestampResampler>> = None;
    for t in 0..n_times {
        let epoch = time.get(t);
        let scale = row_doppler_scale(
            source_frame,
            axis.specmode,
            &epoch,
            fields[t],
            engine,
            obs_pos,
            measures,
        )?;
        if let Some(prev) = &last_resampler
            && (scale - last_scale).abs() == 0.0
        {
            resamplers.push(Arc::clone(prev));
        } else {
            let compiled = Arc::new(TimestampResampler::compile(axis, slice_freqs, scale));
            last_scale = scale;
            last_resampler = Some(Arc::clone(&compiled));
            resamplers.push(compiled);
        }
    }
    Ok(resamplers)
}

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;
