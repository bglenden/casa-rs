// SPDX-License-Identifier: LGPL-3.0-or-later
//! Use the stored observation's update session for in-place visibility updates.

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;

use casa_core::Complex32;
use casa_imaging_runtime::pass::WorkerTeam;
use casa_imaging_runtime::{Admitted, Demand, Reservation, admit, free_memory};
use casa_ms::TARGET_BATCH_BYTES;
use casa_ms::observation_io::{Msv4Observation, UpdateSession};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, PartitionEntry,
    PartitionId, PatchValues, ReadEvent, Roles, TimeSelection, UpdateTarget, VisibilityUnits,
    WeightRequest, WritableRole,
};
use ndarray::{ArrayView3, Axis};

use super::data::{DataBatch, DataStage};
use super::{ArrayGeometry, RowGeometry, resources::NoiseScales};
use crate::Simulator;
use crate::session::error::{SimulatorError, SimulatorResult};
use crate::session::from_observation::{
    OpenedObservation, StoredScan, open_storage, verify_directory,
};

pub(crate) fn patch_observation(
    session: &Simulator,
    opened: OpenedObservation,
) -> SimulatorResult<()> {
    let plan = session.data_plan();
    if session.scans().iter().any(|scan| scan.planned().is_some())
        || plan.has_query()
        || !(plan.components_only() || plan.direct_thermal_only())
    {
        return Err(SimulatorError::not_yet_implemented(
            "MSv4 openfromms supports existing-row component prediction and direct thermal noise (#1055)",
        ));
    }
    patch_scans(
        session,
        opened.source,
        (session.path(), &opened.directory),
        opened.stored_scans.iter().copied().enumerate(),
    )
}

/// Run the same selected DATA program over both old and new acquisitions in
/// the append's private replacement. The simulator's scan ordinals follow
/// call order. Bind their storage addresses by dataset name even if opening
/// the stage assigns different partition or field ordinals.
pub(super) fn patch_append(
    session: &Simulator,
    original: &OpenedObservation,
    stage: &Path,
    appended: &[(usize, String)],
) -> SimulatorResult<()> {
    let resources = session.options().resources;
    let directory = casa_tables::publication::open_directory_identity(stage).map_err(storage)?;
    let Admitted {
        value: source,
        reservation: _opening,
    } = open_storage(stage, resources)?;
    let staged = source.catalogue();
    let old = original.source.catalogue();
    if staged.antennas.len() != old.antennas.len()
        || staged
            .antennas
            .iter()
            .zip(&old.antennas)
            .any(|(new, previous)| {
                new.name != previous.name
                    || new.station != previous.station
                    || new.mount != previous.mount
                    || new.position.as_itrf() != previous.position.as_itrf()
                    || new.dish_diameter != previous.dish_diameter
            })
    {
        return Err(SimulatorError::not_yet_implemented(
            "MSv4 append prediction requires unchanged antenna identities and order (#1055)",
        ));
    }
    let _bindings = admit(
        resources.host(),
        resources.policy(),
        &Demand {
            phase: "binding staged MSv4 append scans",
            memory: (staged.partitions.len() as u64)
                .saturating_mul(128)
                .saturating_add((session.scans().len() as u64).saturating_mul(size_of::<(
                    usize,
                    StoredScan,
                )>()
                    as u64)),
        },
    )
    .map_err(SimulatorError::admission)?;
    let partitions: HashMap<_, _> = (0..staged.partitions.len())
        .map(|index| {
            let id = PartitionId(index as u32);
            (source.dataset_name(id), id)
        })
        .collect();
    let mut scans = Vec::with_capacity(session.scans().len());
    let mut next_acquisition = 0;
    let partition = |name: &str| {
        partitions
            .get(name)
            .copied()
            .ok_or_else(|| storage(format!("dataset {name} is missing from the private append")))
    };
    for (index, entry) in old.partitions.iter().enumerate() {
        let old_id = PartitionId(index as u32);
        let name = original.source.dataset_name(old_id);
        let staged_id = partition(name)?;
        let copied = staged.partition(staged_id);
        if copied.data_groups.len() != entry.data_groups.len()
            || entry
                .data_groups
                .iter()
                .any(|group| copied.data_group(&group.name).is_none())
        {
            return Err(changed_groups(name));
        }
        if !original
            .source
            .same_fixed_visibility_coordinates(old_id, &source, staged_id)
            .map_err(storage)?
        {
            return Err(SimulatorError::not_yet_implemented(format!(
                "MSv4 append prediction coordinates changed in dataset {name} (#1055)"
            )));
        }
    }
    for (index, mut scan) in original.stored_scans.iter().copied().enumerate() {
        scan.partition = partition(original.source.dataset_name(scan.partition))?;
        scans.push((index, scan));
        next_acquisition += session.scans()[index].row_count() as u64;
    }
    for (index, name) in appended {
        scans.push((
            *index,
            StoredScan {
                partition: partition(name)?,
                times: TimeSelection::All,
                first_acquisition: next_acquisition,
            },
        ));
        next_acquisition += session.scans()[*index].row_count() as u64;
    }
    drop(partitions);
    patch_scans(session, source, (stage, &directory), scans.iter().copied())
}

fn patch_scans(
    session: &Simulator,
    source: Msv4Observation,
    (path, directory): (&Path, &File),
    scans: impl Iterator<Item = (usize, StoredScan)> + Clone,
) -> SimulatorResult<()> {
    let plan = session.data_plan();
    if plan.is_empty() {
        return Ok(());
    }
    let opened_groups = session.opened().expect("opened observation");
    let model_target = opened_groups.model_data && plan.predicts();
    let targets: Vec<_> = [
        ("base", true),
        ("corrected", opened_groups.corrected_data),
        ("model", model_target),
    ]
    .into_iter()
    .filter(|(_, present)| *present)
    .map(|(group, _)| UpdateTarget::new(group, WritableRole::Visibilities))
    .collect();
    let indices: Vec<_> = (0..targets.len()).collect();
    // MODEL is the final target and is bound only on predicted scans.
    let scan_targets = |index| {
        let writes_model =
            model_target && plan.predicts_acquisition(index, &session.scans()[index]);
        let count = indices.len() - usize::from(model_target && !writes_model);
        (&indices[..count], writes_model)
    };
    let resources = &session.options().resources;
    let workers = resources.policy().workers(resources.host());
    let team = WorkerTeam::new(workers).map_err(storage)?;
    let batch_budget =
        (free_memory(resources.host(), resources.policy()) as usize / 4).min(TARGET_BATCH_BYTES);
    let active = |index| plan.updates_acquisition(index, &session.scans()[index]);
    let mut decode = 0;
    for (index, scan) in scans.clone() {
        let partition = scan.partition;
        if active(index) {
            let airmass = needs_exposure(session, index);
            let entry = source.catalogue().partition(partition);
            if airmass && !source.has_exposure(partition) {
                return Err(SimulatorError::not_yet_implemented(format!(
                    "MSv4 Tsys noise requires EFFECTIVE_INTEGRATION_TIME in partition {partition:?} (#1055)"
                )));
            }
            for target in &targets[..scan_targets(index).0.len()] {
                let (_, group) = entry
                    .data_group(&target.data_group)
                    .ok_or_else(|| changed_groups(source.dataset_name(partition)))?;
                if group.units != VisibilityUnits::Jansky {
                    return Err(SimulatorError::not_yet_implemented(format!(
                        "an MSv4 simulator DATA update requires Jy in data group {} of partition {:?}; the stored unit is {:?} (#1055)",
                        group.name, partition, group.units
                    )));
                }
            }
            decode = decode.max(
                source
                    .payload_decode_bytes(&request(scan, entry, batch_budget, airmass))
                    .map_err(storage)?,
            );
        }
    }
    verify_directory(path, directory)?;
    let update = UpdateSession::over_msv4(source, &targets).map_err(storage)?;
    for (index, scan) in scans.clone() {
        if active(index) {
            let patch = ScanPatch::new(
                session,
                &update,
                index,
                scan,
                batch_budget,
                scan_targets(index),
                decode,
            )?;
            drop(patch);
        }
    }
    for (index, scan) in scans {
        if active(index) {
            ScanPatch::new(
                session,
                &update,
                index,
                scan,
                batch_budget,
                scan_targets(index),
                decode,
            )?
            .write(session, &update, &team, (path, directory))?;
        }
    }
    Ok(())
}

fn changed_groups(name: &str) -> SimulatorError {
    SimulatorError::not_yet_implemented(format!(
        "MSv4 simulator data group layout changed in dataset {name} (#1055)"
    ))
}

/// Only selected thermal applications on this scan and window can ask
/// for exposure. Another phase can use a different window or noise mode.
fn needs_exposure(session: &Simulator, index: usize) -> bool {
    let scan = &session.scans()[index];
    session
        .data_plan()
        .phases()
        .iter()
        .filter(|phase| phase.selection.contains_scan(scan))
        .flat_map(|phase| phase.corruptions_for_window(index, scan.spectral_window_id))
        .flat_map(|(terms, _)| terms)
        .any(crate::corrupt::NoiseApplication::varies_by_row)
}

struct ScanPatch<'a> {
    index: usize,
    request: AccessRequest,
    rows: usize,
    buffer_bytes: usize,
    targets: &'a [usize],
    writes_model: bool,
    stage: DataStage<'a>,
    scan: StoredScan,
    scales: NoiseScales,
    _memory: Reservation,
}

impl<'a> ScanPatch<'a> {
    fn new(
        session: &'a Simulator,
        update: &UpdateSession,
        index: usize,
        scan: StoredScan,
        batch_budget: usize,
        (targets, writes_model): (&'a [usize], bool),
        decode: usize,
    ) -> SimulatorResult<Self> {
        let resources = &session.options().resources;
        let workers = resources.policy().workers(resources.host());
        let entry = update.observation().catalogue().partition(scan.partition);
        let channels = entry.frequencies_hz.len();
        let correlations = entry.correlations.len();
        let airmass = needs_exposure(session, index);
        let request = request(scan, entry, batch_budget, airmass);
        let antennas = session.antennas().len();
        // EXPOSURE is [time, baseline]; one integration can give the
        // same antenna a different Tsys scale on each baseline.
        let scales = NoiseScales::of(session.data_plan(), channels, None);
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
        .expect("the visibility update plan is nonempty");
        let memory = buffer_bytes
            .saturating_add(decode)
            .saturating_add(update.write_bytes(&request, targets).map_err(storage)?)
            .saturating_add(rows.saturating_mul(
                size_of::<RowGeometry>()
                    + channels
                        * correlations
                        * ((1 + usize::from(writes_model)) * size_of::<Complex32>()
                            + size_of::<bool>()),
            ));
        let reservation = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the simulator's stored prediction or thermal-noise update",
                memory: (memory as u64)
                    .saturating_add(stage.bytes(rows, workers, rows))
                    .saturating_add(stage.minimum_grid_bytes())
                    .saturating_add(scales.bytes(rows, workers))
                    .saturating_add(if airmass {
                        (antennas as u64).saturating_mul(
                            (size_of::<casa_core::measures::MPosition>() + 64) as u64,
                        )
                    } else {
                        0
                    }),
            },
        )
        .map_err(SimulatorError::admission)?;
        Ok(Self {
            index,
            request,
            rows,
            buffer_bytes,
            targets,
            writes_model,
            stage,
            scan,
            scales,
            _memory: reservation,
        })
    }

    fn write(
        mut self,
        session: &Simulator,
        update: &UpdateSession,
        team: &WorkerTeam,
        (path, directory): (&Path, &File),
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
        verify_directory(path, directory)?;
        let mut traversal = update
            .observation()
            .bind_read(&self.request)
            .map_err(storage)?;
        let mut updater = update
            .updater(&self.request, self.targets)
            .map_err(storage)?;
        let mut buffers = BatchBuffers::with_envelope(self.buffer_bytes);
        let mut work = Samples::default();
        let scan = &session.scans()[self.index];
        let array = self
            .request
            .roles
            .exposure
            .then(|| {
                let observation = &session.observations()[scan.observation_id as usize];
                ArrayGeometry::new(
                    &observation.telescope,
                    session.antennas(),
                    session.options().measures.clone(),
                )
            })
            .transpose()?;
        let mut acquisition = self.scan.first_acquisition;
        while let Some(event) = traversal.next(&mut buffers).map_err(storage)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            verify_directory(path, directory)?;
            work.prepare(&batch, self.writes_model);
            if let Some(array) = &array {
                work.airmasses(
                    &batch,
                    array,
                    scan.phase_center_rad,
                    session.antennas().len(),
                )?;
            }
            let [rows, channels, correlations] = batch.shape();
            let runs = [(self.index, 0, rows)];
            self.stage.apply(
                team,
                DataBatch {
                    rows: &work.geometry,
                    runs: &runs,
                    first_row: acquisition,
                    flags: None,
                    stored: batch
                        .group
                        .values
                        .as_ref()
                        .and_then(|values| values.as_slice()),
                },
                &mut work.values,
                &self.scales,
                false,
            )?;
            acquisition += rows as u64;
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
            if self.writes_model {
                let unity = ArrayView3::from_shape(shape, &work.unity).expect("the batch's unity");
                values.push(PatchValues::Visibilities {
                    values: unity,
                    written: Some(mask),
                });
            }
            updater.write(&batch, &values).map_err(storage)?;
        }
        verify_directory(path, directory)?;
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
    fn prepare(&mut self, batch: &casa_observation::VisibilityBatch<'_>, writes_model: bool) {
        self.geometry.clear();
        self.mask.clear();
        let [count, channels, correlations] = batch.shape();
        let elements = channels * correlations;
        self.values.resize(count * elements, Complex32::new(0., 0.));
        self.values.fill(Complex32::new(0., 0.));
        if writes_model {
            self.unity.resize(count * elements, Complex32::new(1., 0.));
        }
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

    fn airmasses(
        &mut self,
        batch: &casa_observation::VisibilityBatch<'_>,
        array: &ArrayGeometry<'_>,
        direction: [f64; 2],
        antennas: usize,
    ) -> SimulatorResult<()> {
        let exposure = batch.timing.exposure_s.expect("exposure role");
        let baselines = batch.baselines.len();
        for (integration, rows) in self.geometry.chunks_mut(baselines).enumerate() {
            let airmass = array.airmasses(direction, rows[0].time_s, antennas)?;
            for (baseline, row) in rows.iter_mut().enumerate() {
                let sample = integration * baselines + baseline;
                row.airmass = [airmass[row.antenna1], airmass[row.antenna2]];
                row.exposure_s = exposure.get(sample, baselines);
            }
        }
        Ok(())
    }
}

fn request(
    scan: StoredScan,
    entry: &PartitionEntry,
    batch_target: usize,
    exposure: bool,
) -> AccessRequest {
    let roles = Roles {
        values: true,
        flags: false,
        weights: true,
        uvw: true,
        time_centroid: false,
        interval: false,
        exposure,
        scan: false,
    };
    let channels = entry.frequencies_hz.len();
    // This request takes all products and has no gather scratch. Its store
    // must be able to deliver one whole integration before admission can
    // charge that integration, its decode, prediction, and write buffers.
    let one_time = entry
        .baselines
        .len()
        .saturating_mul(roles.sample_bytes(
            channels,
            entry.correlations.len(),
            true,
            usize::from(exposure),
        ))
        .saturating_add(roles.time_bytes(0));
    AccessRequest {
        partitions: vec![scan.partition],
        data_group: "base".into(),
        roles,
        weights: WeightRequest::Stored,
        channels: 0..channels,
        times: scan.times,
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
