// SPDX-License-Identifier: LGPL-3.0-or-later
//! Use the stored observation's update session for in-place component prediction.

use casa_core::Complex32;
use casa_imaging_runtime::pass::WorkerTeam;
use casa_imaging_runtime::{Demand, Reservation, admit, free_memory};
use casa_ms::TARGET_BATCH_BYTES;
use casa_ms::observation_io::UpdateSession;
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, PartitionEntry,
    PartitionId, PatchValues, ReadEvent, Roles, TimeRange, TimeSelection, UpdateTarget,
    VisibilityUnits, WeightRequest, WritableRole,
};
use ndarray::{ArrayView3, Axis};

use super::data::{DataBatch, DataStage};
use super::{RowGeometry, resources::NoiseScales};
use crate::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::from_observation::{OpenedObservation, verify_directory};

pub(crate) fn patch_observation(
    session: &Simulator,
    opened: OpenedObservation,
) -> SimulatorResult<()> {
    let plan = session.data_plan();
    if session.scans().iter().any(|scan| scan.planned().is_some())
        || plan.has_query()
        || !plan.components_only()
    {
        return Err(SimulatorError::not_yet_implemented(
            "only existing-row component prediction is currently supported after openfromms on MSv4 (#1055)",
        ));
    }
    if plan.is_empty() {
        return Ok(());
    }
    let opened_groups = session.opened().expect("opened observation");
    let targets: Vec<_> = [
        ("base", true),
        ("corrected", opened_groups.corrected_data),
        ("model", opened_groups.model_data),
    ]
    .into_iter()
    .filter(|(_, present)| *present)
    .map(|(group, _)| UpdateTarget::new(group, WritableRole::Visibilities))
    .collect();
    let indices: Vec<_> = (0..targets.len()).collect();
    let resources = &session.options().resources;
    let workers = resources.policy().workers(resources.host());
    let team = WorkerTeam::new(workers).map_err(storage)?;
    let batch_budget =
        (free_memory(resources.host(), resources.policy()) as usize / 4).min(TARGET_BATCH_BYTES);
    let active = |index| plan.predicts_acquisition(index, &session.scans()[index]);
    let mut decode = 0;
    for (index, &(partition, times)) in opened.stored_scans.iter().enumerate() {
        if active(index) {
            let entry = opened.source.catalogue().partition(partition);
            for target in &targets {
                let (_, group) = entry.data_group(&target.data_group).expect("opened group");
                if group.units != VisibilityUnits::Jansky {
                    return Err(SimulatorError::not_yet_implemented(format!(
                        "MSv4 simulator component prediction requires Jy in data group {} of partition {:?}; the stored unit is {:?} (#1055)",
                        group.name, partition, group.units
                    )));
                }
            }
            decode = decode.max(
                opened
                    .source
                    .payload_decode_bytes(&request(partition, times, entry, batch_budget))
                    .map_err(storage)?,
            );
        }
    }
    verify_directory(session.path(), &opened.directory)?;
    let update = UpdateSession::over_msv4(opened.source, &targets).map_err(storage)?;
    for index in 0..opened.stored_scans.len() {
        if active(index) {
            let patch = ScanPatch::new(
                session,
                &update,
                index,
                opened.stored_scans[index],
                batch_budget,
                &indices,
                decode,
            )?;
            drop(patch);
        }
    }
    for index in 0..opened.stored_scans.len() {
        if active(index) {
            ScanPatch::new(
                session,
                &update,
                index,
                opened.stored_scans[index],
                batch_budget,
                &indices,
                decode,
            )?
            .write(session, &update, &indices, &team, &opened.directory)?;
        }
    }
    Ok(())
}

struct ScanPatch<'a> {
    index: usize,
    request: AccessRequest,
    rows: usize,
    buffer_bytes: usize,
    stage: DataStage<'a>,
    _memory: Reservation,
}

impl<'a> ScanPatch<'a> {
    fn new(
        session: &'a Simulator,
        update: &UpdateSession,
        index: usize,
        (partition, times): (PartitionId, TimeRange),
        batch_budget: usize,
        targets: &[usize],
        decode: usize,
    ) -> SimulatorResult<Self> {
        let resources = &session.options().resources;
        let workers = resources.policy().workers(resources.host());
        let entry = update.observation().catalogue().partition(partition);
        let channels = entry.frequencies_hz.len();
        let correlations = entry.correlations.len();
        let request = request(partition, times, entry, batch_budget);
        let estimate = update.observation().estimate(&request).map_err(storage)?;
        let buffer_bytes = estimate.peak_buffer_bytes();
        let rows = estimate.partitions[0].samples_per_batch();
        let stage = DataStage::for_scans(
            session,
            (correlations, channels),
            resources.prediction_backend(),
            index..index + 1,
            true,
        )?
        .expect("the prediction plan is nonempty");
        let memory = buffer_bytes
            .saturating_add(decode)
            .saturating_add(update.write_bytes(&request, targets).map_err(storage)?)
            .saturating_add(rows.saturating_mul(
                size_of::<RowGeometry>()
                    + channels * correlations * (2 * size_of::<Complex32>() + size_of::<bool>()),
            ));
        let reservation = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the simulator's stored component prediction and update",
                memory: (memory as u64)
                    .saturating_add(stage.bytes(rows, workers, rows))
                    .saturating_add(stage.minimum_grid_bytes()),
            },
        )
        .map_err(SimulatorError::admission)?;
        Ok(Self {
            index,
            request,
            rows,
            buffer_bytes,
            stage,
            _memory: reservation,
        })
    }

    fn write(
        mut self,
        session: &Simulator,
        update: &UpdateSession,
        targets: &[usize],
        team: &WorkerTeam,
        directory: &std::fs::File,
    ) -> SimulatorResult<()> {
        let workers = session
            .options()
            .resources
            .policy()
            .workers(session.options().resources.host());
        self.stage.start(
            self.rows,
            workers,
            self.stage.minimum_grid_bytes(),
            self.rows,
        );
        verify_directory(session.path(), directory)?;
        let mut traversal = update
            .observation()
            .bind_read(&self.request)
            .map_err(storage)?;
        let mut updater = update.updater(&self.request, targets).map_err(storage)?;
        let mut buffers = BatchBuffers::with_envelope(self.buffer_bytes);
        let mut work = Samples::default();
        let scales = NoiseScales::of(session.data_plan(), self.request.channels.len(), None);
        while let Some(event) = traversal.next(&mut buffers).map_err(storage)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            verify_directory(session.path(), directory)?;
            work.prepare(&batch);
            let [rows, channels, correlations] = batch.shape();
            let runs = [(self.index, 0, rows)];
            self.stage.apply(
                team,
                DataBatch {
                    rows: &work.geometry,
                    runs: &runs,
                    first_row: 0,
                    flags: None,
                    stored: batch
                        .group
                        .values
                        .as_ref()
                        .and_then(|values| values.as_slice()),
                },
                &mut work.values,
                &scales,
                false,
            )?;
            let shape = (rows, channels, correlations);
            let mask = ArrayView3::from_shape(shape, &work.mask).expect("the batch's mask");
            let data = ArrayView3::from_shape(shape, &work.values).expect("the batch's values");
            let patch = PatchValues::Visibilities {
                values: data,
                written: Some(mask),
            };
            let opened = session.opened().expect("opened observation");
            let mut values = vec![patch];
            if opened.corrected_data {
                values.push(patch);
            }
            if opened.model_data {
                let unity = ArrayView3::from_shape(shape, &work.unity).expect("the batch's unity");
                values.push(PatchValues::Visibilities {
                    values: unity,
                    written: Some(mask),
                });
            }
            updater.write(&batch, &values).map_err(storage)?;
        }
        verify_directory(session.path(), directory)?;
        updater.finish().map_err(storage)?;
        Ok(())
    }
}

#[derive(Default)]
struct Samples {
    geometry: Vec<RowGeometry>,
    values: Vec<Complex32>,
    mask: Vec<bool>,
    unity: Vec<Complex32>,
}

impl Samples {
    fn prepare(&mut self, batch: &casa_observation::VisibilityBatch<'_>) {
        self.geometry.clear();
        self.mask.clear();
        let [count, channels, correlations] = batch.shape();
        let elements = channels * correlations;
        self.values.resize(count * elements, Complex32::new(0., 0.));
        self.values.fill(Complex32::new(0., 0.));
        self.unity.resize(count * elements, Complex32::new(1., 0.));
        let uvw = batch.group.uvw.expect("UVW role").metres();
        let weights = batch.group.weights.expect("weight role");
        let baselines = &batch.catalogue.partition(batch.partition).baselines;
        let offset = batch.time.origin().as_mjd() * 86_400.0;
        for (row, uvw) in uvw.rows().into_iter().enumerate() {
            let present = weights
                .index_axis(Axis(0), row)
                .iter()
                .any(|weight| weight.is_finite());
            let uvw_m = if present {
                [uvw[0], uvw[1], uvw[2]]
            } else {
                [0.; 3]
            };
            let baseline = baselines[row % baselines.len()];
            self.geometry.push(RowGeometry {
                antenna1: baseline.antenna1.0 as usize,
                antenna2: baseline.antenna2.0 as usize,
                uvw_m,
                time_s: offset + batch.time.offsets_s()[row / baselines.len()],
                ..RowGeometry::default()
            });
            self.mask.extend(std::iter::repeat_n(present, elements));
        }
    }
}

fn request(
    partition: PartitionId,
    time: TimeRange,
    entry: &PartitionEntry,
    batch_target: usize,
) -> AccessRequest {
    let roles = Roles {
        values: true,
        flags: false,
        weights: true,
        uvw: true,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: false,
    };
    let channels = entry.frequencies_hz.len();
    // This request takes all products and has no gather scratch. Its store
    // must be able to deliver one whole integration before admission can
    // charge that integration, its decode, prediction, and write buffers.
    let one_time = entry
        .baselines
        .len()
        .saturating_mul(roles.sample_bytes(channels, entry.correlations.len(), true, 0))
        .saturating_add(roles.time_bytes(0));
    AccessRequest {
        partitions: vec![partition],
        data_group: "base".into(),
        roles,
        weights: WeightRequest::Stored,
        channels: 0..channels,
        times: TimeSelection::Within(time),
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: batch_target.max(one_time),
    }
}

fn storage(error: impl std::fmt::Display) -> SimulatorError {
    SimulatorError::raised(format!(
        "update the simulator's stored observation: {error}"
    ))
}
