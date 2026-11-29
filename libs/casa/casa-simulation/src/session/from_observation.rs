// SPDX-License-Identifier: LGPL-3.0-or-later
//! Restore the simulator's fixed-field prediction context from a stored observation.

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

use casa_core::measures::EpochRef;
use casa_core::measures::direction::DirectionRef;
use casa_core::quanta::Unit;
use casa_imaging_runtime::{Admitted, Demand, Reservation, admit, free_memory};
use casa_ms::TARGET_BATCH_BYTES;
use casa_ms::observation_io::{Msv4Observation, OpenOptions};
use casa_observation::{
    AccessRequest, AntennaId, BatchBuffers, CorrelationRequest, Estimate, FieldSelection, Grouping,
    Observation as StoredObservation, ObservationError, PartitionId, ReadEvent, Roles, TimeRange,
    TimeSelection, VisibilityUnits, WeightRequest,
};

use super::error::{SimulatorError, SimulatorResult};
use super::feeds::{Feed, perfect_feeds};
use super::fields::Field;
use super::from_ms::OpenedMs;
use super::observe::{Observation, ObserveManySpec, Scan, ScanRows, StateSpec};
use super::spectral::{DataDescription, SpectralWindow};
use super::{Simulator, SimulatorFormat, SimulatorOptions, array::Antenna};

/// The admitted source and its persisted address for each restored simulator scan.
pub(crate) struct OpenedObservation {
    pub(crate) source: Msv4Observation,
    pub(crate) stored_scans: Vec<StoredScan>,
    pub(crate) directory: std::fs::File,
    _opening: Reservation,
}

/// A stored scan's coordinate window and canonical acquisition ordinal.
#[derive(Clone, Copy)]
pub(crate) struct StoredScan {
    pub(crate) partition: PartitionId,
    pub(crate) times: TimeSelection,
    /// First sample's ordinal in the processing set's complete ordered grids.
    /// This keeps the seeded sampler independent of selections and batching.
    pub(crate) first_acquisition: u64,
}

pub(crate) fn verify_directory(path: &Path, directory: &std::fs::File) -> SimulatorResult<()> {
    let captured = directory.metadata().map_err(storage)?;
    let current = std::fs::metadata(path).map_err(storage)?;
    if (captured.dev(), captured.ino()) != (current.dev(), current.ino()) {
        return Err(SimulatorError::raised(
            "MSv4 changed since the stored scans were read",
        ));
    }
    Ok(())
}

pub(super) fn open(path: &Path, options: SimulatorOptions) -> SimulatorResult<Simulator> {
    let directory = casa_tables::publication::open_directory_identity(path).map_err(storage)?;
    let Admitted {
        value: source,
        reservation: opening,
    } = open_storage(path, options.resources)?;
    let mut session = Simulator::open_with_format(path, options, SimulatorFormat::Msv4);
    let stored_scans = restore(&mut session, &source)?;
    session.scan_memory = Some(Reservation::none());
    verify_directory(path, &directory)?;
    session.opened_observation = Some(OpenedObservation {
        source,
        stored_scans,
        directory,
        _opening: opening,
    });
    Ok(session)
}

pub(crate) fn open_storage(
    path: &Path,
    resources: super::SessionResources,
) -> SimulatorResult<Admitted<Msv4Observation>> {
    let mut opening = Reservation::none();
    let mut refused = None;
    let mut grant = |bytes: usize| {
        let extra = (bytes as u64).saturating_sub(opening.memory());
        if extra == 0 {
            return Ok(());
        }
        match admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the simulator's stored observation catalogue",
                memory: extra,
            },
        ) {
            Ok(grant) => {
                opening.join(grant);
                Ok(())
            }
            Err(error) => {
                refused = Some(error);
                Err(ObservationError::OverBudget {
                    what: "the simulator's stored observation catalogue",
                    required: bytes,
                    budget: opening.memory() as usize,
                })
            }
        }
    };
    let source = Msv4Observation::open_granted(path, &OpenOptions::default(), &mut grant)
        .map_err(|error| refused.map_or_else(|| storage(error), SimulatorError::admission))?;
    let retained = source.held_bytes() as u64;
    if retained > opening.memory() {
        opening.join(
            admit(
                resources.host(),
                resources.policy(),
                &Demand {
                    phase: "the simulator's stored observation catalogue",
                    memory: retained - opening.memory(),
                },
            )
            .map_err(SimulatorError::admission)?,
        );
    }
    opening.retain(retained);
    Ok(Admitted {
        value: source,
        reservation: opening,
    })
}

impl Simulator {
    /// Confirm the private thermal-noise stage has an occupied SD geometry.
    /// A finite weight identifies a real sample even if that sample is flagged.
    pub(crate) fn validate_single_dish_noise_source(&self) -> SimulatorResult<()> {
        let unavailable = || {
            SimulatorError::not_yet_implemented(
                "MSv4 single-dish thermal noise requires an occupied one-antenna observation with zero UVW (#1055)",
            )
        };
        let opened = self.opened_observation.as_ref().ok_or_else(unavailable)?;
        let source = &opened.source;
        let catalogue = source.catalogue();
        if catalogue.antennas.len() != 1 {
            return Err(unavailable());
        }
        let resources = &self.options.resources;
        let mut occupied = false;
        for (index, partition) in catalogue.partitions.iter().enumerate() {
            let [baseline] = partition.baselines.as_slice() else {
                return Err(unavailable());
            };
            if baseline.antenna1 != baseline.antenna2 {
                return Err(unavailable());
            }
            let available = free_memory(resources.host(), resources.policy()) as usize;
            let (request, estimate, decode) =
                plan_dish_noise_read(source, PartitionId(index as u32), available)?;
            let _geometry = admit(
                resources.host(),
                resources.policy(),
                &Demand {
                    phase: "the persisted single-dish noise geometry",
                    memory: estimate.peak_held_bytes().saturating_add(decode) as u64,
                },
            )
            .map_err(SimulatorError::admission)?;
            let mut traversal = source.bind_read(&request).map_err(storage)?;
            let mut buffers = BatchBuffers::with_envelope(estimate.peak_buffer_bytes());
            while let Some(event) = traversal.next(&mut buffers).map_err(storage)? {
                let ReadEvent::Batch(batch) = event else {
                    continue;
                };
                let weights = batch.group.weights.expect("weight role");
                let uvw = batch.group.uvw.expect("UVW role").metres();
                for (weights, uvw) in weights.outer_iter().zip(uvw.rows()) {
                    if weights.iter().any(|weight| weight.is_finite()) {
                        if uvw.iter().any(|&value| value != 0.0) {
                            return Err(unavailable());
                        }
                        occupied = true;
                    }
                }
            }
        }
        verify_directory(self.path(), &opened.directory)?;
        if occupied { Ok(()) } else { Err(unavailable()) }
    }

    pub(super) fn plan_observation_append(
        &mut self,
        spec: &ObserveManySpec,
    ) -> SimulatorResult<()> {
        let feed = self.observation_append_feed(spec)?;
        // The caller owns spec. Admit the session's copies, the perfect feed
        // and the field/direction indices that plan_pointings builds before
        // it knows whether any planned rows will be accepted.
        let mut retained = size_of::<Feed>()
            .saturating_mul(self.antennas.len())
            .saturating_add(4 * size_of::<StateSpec>())
            .saturating_add(spec.state.obs_mode.len());
        if spec.add_observation {
            retained = retained.saturating_add(
                (4 * size_of::<Observation>())
                    .saturating_add(spec.project.len())
                    .saturating_add(spec.observer.len())
                    .saturating_add(self.telescope.len()),
            );
        }
        let per_pointing = 2 * (size_of::<usize>() + size_of::<Option<[f64; 2]>>());
        let working = retained.saturating_add(spec.pointings.len().saturating_mul(per_pointing));
        let resources = &self.options.resources;
        let mut reservation = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the MSv4 simulator's appended scan plan",
                memory: working as u64,
            },
        )
        .map_err(SimulatorError::admission)?;
        let earlier_feeds =
            std::mem::replace(&mut self.feeds, perfect_feeds(feed, self.antennas.len()));
        if let Err(error) = self.plan_pointings(spec) {
            self.feeds = earlier_feeds;
            return Err(error);
        }
        reservation.retain(retained as u64);
        self.scan_memory
            .as_mut()
            .expect("opened simulation scan reservation")
            .join(reservation);
        Ok(())
    }

    /// The perfect feed for the admitted stored window.
    fn observation_append_feed(&self, spec: &ObserveManySpec) -> SimulatorResult<&'static str> {
        let opened = self
            .opened_observation
            .as_ref()
            .expect("held processing set");
        let catalogue = opened.source.catalogue();
        if self.scans.iter().any(|scan| scan.planned().is_some()) {
            return Err(append_refusal(
                "one observe or observemany call is supported",
            ));
        }
        let original_scans = opened.stored_scans.len();
        if !self.data_plan.is_empty()
            && !(self
                .data_plan
                .single_incremental_component_prediction(original_scans)
                || self.data_plan.single_simple_noise(original_scans))
        {
            return Err(append_refusal(
                "before observe or observemany, only one incremental component-list prediction or one simple-noise application is supported",
            ));
        }
        check_append_groups(&opened.source)?;
        let max_scan = self
            .scans
            .iter()
            .map(|scan| scan.scan_number)
            .max()
            .unwrap_or(0);
        let scans = usize::from(!spec.pointings.is_empty())
            + spec
                .pointings
                .windows(2)
                .filter(|pair| pair[0].source != pair[1].source)
                .count();
        if i32::try_from(scans)
            .ok()
            .and_then(|scans| max_scan.checked_add(scans))
            .is_none()
        {
            return Err(append_refusal(
                "the stored scan numbers leave no next scan number",
            ));
        }
        let state = &spec.state;
        if !state.sig
            || state.reference
            || state.cal != 0.0
            || state.load != 0.0
            || state.sub_scan != 0
        {
            return Err(append_refusal(
                "nondefault STATE values cannot be represented",
            ));
        }
        let partition = catalogue
            .partitions
            .iter()
            .find(|part| part.spectral_window == spec.spectral_window)
            .ok_or_else(|| {
                SimulatorError::refused(format!(
                    "Spectral window named {} not yet defined",
                    spec.spectral_window,
                ))
            })?;
        let mode = match partition
            .receptors
            .get(&AntennaId(0))
            .map(|r| r.types.as_slice())
        {
            Some(types) if types == ["X", "Y"] => "perfect X Y",
            Some(types) if types == ["R", "L"] => "perfect R L",
            _ => {
                return Err(append_refusal(
                    "the window needs a uniform two-receptor feed",
                ));
            }
        };
        let expected = if mode == "perfect X Y" {
            ["X", "Y"]
        } else {
            ["R", "L"]
        };
        if (0..self.antennas.len()).any(|id| {
            partition
                .receptors
                .get(&AntennaId(id as u32))
                .is_none_or(|r| r.types != expected)
        }) {
            return Err(append_refusal(
                "the window needs a uniform two-receptor feed",
            ));
        }
        Ok(mode)
    }

    pub(super) fn write_observation_append(
        &self,
        source: OpenedObservation,
    ) -> SimulatorResult<Vec<casa_ms::observation_io::creation::Loss>> {
        let original_scans = source.stored_scans.len();
        let plan = &self.data_plan;
        let patch = (!self.data_plan.is_empty()).then_some(self);
        if plan.has_steps_before_append(original_scans) {
            if !(plan.single_incremental_component_prediction(original_scans)
                || plan.single_simple_noise(original_scans)
                || plan.components_then_simple_noise(original_scans, self.scans.len())
                || plan.simple_noise_then_components(original_scans, self.scans.len()))
            {
                return Err(append_refusal(
                    "incremental component-list prediction before append permits only one subsequent simple-noise application, and simple noise before append permits one subsequent incremental component-list prediction",
                ));
            }
        } else if patch.is_some()
            && (plan.has_query()
                || !(plan.components_only()
                    || plan.direct_thermal_only()
                    || plan.append_simple_noise_and_components(self.scans.len())))
        {
            return Err(append_refusal(
                "append permits component-list prediction, direct thermal noise, or one incremental component prediction and one simple-noise application with the same field and window selection and scan extent",
            ));
        }
        let resources = self.options.resources;
        let _metadata = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the MSv4 append's copied simulation metadata",
                memory: self.copied_metadata_bytes(),
            },
        )
        .map_err(SimulatorError::admission)?;
        verify_directory(self.path(), &source.directory)?;
        let Admitted {
            value: telescope,
            reservation: _telescope,
        } = append_telescope(&source, &resources)?;
        verify_directory(self.path(), &source.directory)?;
        let mut segment = self.append_context(self.path());
        segment.data_plan = Default::default();
        segment.format = self.format;
        segment.telescope = telescope;
        segment.scans.extend(
            self.scans
                .iter()
                .filter(|scan| scan.planned().is_some())
                .cloned(),
        );
        crate::write::append_processing_set(&segment, &source, patch)
    }
}

fn check_append_groups(opened: &Msv4Observation) -> SimulatorResult<()> {
    let catalogue = opened.catalogue();
    if catalogue.observations.len() != 1 {
        return Err(append_refusal("the stored observation needs one session"));
    }
    for partition in &catalogue.partitions {
        let base = partition
            .data_group("base")
            .map(|(_, group)| group)
            .filter(|group| group.units == VisibilityUnits::Jansky)
            .ok_or_else(|| append_refusal("the stored observation needs its base Jy group"))?;
        for group in partition
            .data_groups
            .iter()
            .filter(|group| group.name != "base")
        {
            if !matches!(group.name.as_str(), "corrected" | "model") {
                return Err(append_refusal(
                    "only base, corrected and model groups can be continued",
                ));
            }
            if group.units != VisibilityUnits::Jansky {
                return Err(append_refusal(
                    "the stored corrected and model groups must use Jy",
                ));
            }
            if group.flags != base.flags
                || group.weights != base.weights
                || group.uvw != base.uvw
                || group.uvw_frame != base.uvw_frame
            {
                return Err(append_refusal(
                    "the stored groups must share base flags, weights and UVW",
                ));
            }
        }
    }
    if !opened.data_groups_share_field_and_source() {
        return Err(append_refusal(
            "the stored groups must share the same field_and_source dataset",
        ));
    }
    Ok(())
}

fn append_telescope(
    opened: &OpenedObservation,
    resources: &super::SessionResources,
) -> SimulatorResult<Admitted<String>> {
    let mut admitted = Reservation::none();
    let mut refused = None;
    let mut grant = |required: usize| {
        let extra = (required as u64).saturating_sub(admitted.memory());
        if extra == 0 {
            return Ok(());
        }
        match admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the stored MSv4 telescope declaration",
                memory: extra,
            },
        ) {
            Ok(reservation) => {
                admitted.join(reservation);
                Ok(())
            }
            Err(error) => {
                refused = Some(error);
                Err(ObservationError::OverBudget {
                    what: "the stored MSv4 telescope declaration",
                    required,
                    budget: admitted.memory() as usize,
                })
            }
        }
    };
    let names = opened
        .source
        .declared_telescopes(&mut grant)
        .map_err(|error| {
            refused.map_or_else(
                || append_refusal(&error.to_string()),
                SimulatorError::admission,
            )
        })?;
    let name = names
        .into_iter()
        .next()
        .expect("one stored observing session");
    admitted.retain(name.capacity() as u64);
    Ok(Admitted {
        value: name,
        reservation: admitted,
    })
}

fn append_refusal(reason: &str) -> SimulatorError {
    SimulatorError::not_yet_implemented(format!("append to an existing MSv4: {reason} (#1055)"))
}

fn restore(
    session: &mut Simulator,
    source: &dyn StoredObservation,
) -> SimulatorResult<Vec<StoredScan>> {
    let catalogue = source.catalogue();
    let mut shape = request(vec![PartitionId(0)]);
    let mut integrations = 0usize;
    let mut grid_scratch = 0usize;
    for index in 0..catalogue.partitions.len() {
        shape.partitions[0] = PartitionId(index as u32);
        let estimate = source.estimate(&shape).map_err(storage)?;
        let entry = catalogue.partition(PartitionId(index as u32));
        let times = estimate.partitions[0].times;
        integrations = integrations.saturating_add(times);
        // The base grid stays live while each scratch group's grid is
        // checked. These are owned copies of the source's coordinates.
        let grid = times.saturating_mul(16).saturating_add(
            entry
                .baselines
                .len()
                .saturating_mul(size_of::<casa_observation::OrderedBaseline>()),
        );
        grid_scratch = grid_scratch.max(grid.saturating_mul(2));
    }
    let memory = (catalogue.held_bytes() as u64)
        .saturating_mul(2)
        .saturating_add((integrations as u64).saturating_mul(
            (size_of::<Scan>() + size_of::<StoredScan>() + 12 * size_of::<usize>()) as u64,
        ))
        .saturating_add(grid_scratch as u64);
    let resources = session.options.resources;
    let metadata = Arc::new(
        admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "the simulator's stored scans and geometry",
                memory,
            },
        )
        .map_err(SimulatorError::admission)?,
    );
    session.description_memory = Some(metadata.clone());
    restore_axes(session, source)?;
    session.scans = Vec::with_capacity(integrations);
    let scratch = |name| {
        catalogue
            .partitions
            .iter()
            .all(|p| p.data_group(name).is_some())
    };
    let mut opened = OpenedMs {
        acquisitions: Default::default(),
        model_data: scratch("model"),
        corrected_data: scratch("corrected"),
        scan_times_s: Vec::with_capacity(integrations),
        integration_times_s: Vec::with_capacity(integrations),
    };
    let mut addresses = Vec::with_capacity(integrations);
    let mut row = 0;
    for (index, entry) in catalogue.partitions.iter().enumerate() {
        for (name, present) in [
            ("model", opened.model_data),
            ("corrected", opened.corrected_data),
        ] {
            if entry.data_group(name).is_some() != present {
                return Err(refuse(
                    "scratch visibility groups are inconsistent across partitions",
                ));
            }
        }
        let (_, base) = entry
            .data_group("base")
            .ok_or_else(|| refuse("base visibility group is absent"))?;
        if base.uvw_frame.effective != DirectionRef::J2000 || entry.time_scale != EpochRef::UTC {
            return Err(refuse("this profile requires J2000 UVW and UTC times"));
        }
        let id = PartitionId(index as u32);
        let grid = source.grid(id, "base").map_err(storage)?;
        for group in entry
            .data_groups
            .iter()
            .filter(|group| matches!(group.name.as_str(), "corrected" | "model"))
        {
            if group.uvw != base.uvw
                || group.uvw_frame != base.uvw_frame
                || source
                    .grid(id, &group.name)
                    .map_err(storage)?
                    .field_per_time
                    != grid.field_per_time
            {
                return Err(refuse(
                    "a scratch visibility group has different field or UVW geometry",
                ));
            }
        }
        let count = grid.times_s.len();
        let mut start = 0;
        while start < count {
            let field = grid.field_per_time[start].0 as usize;
            let scan = grid.scan_per_time[start];
            let len = (start..count)
                .take_while(|&time| {
                    grid.field_per_time[time].0 as usize == field
                        && grid.scan_per_time[time] == scan
                })
                .count();
            let times: Vec<_> = grid.times_s[start..start + len]
                .iter()
                .map(|offset| grid.time_origin.as_mjd() * 86_400.0 + offset)
                .collect();
            let phase = session.fields[field].direction_rad;
            let rows = len * entry.baselines.len();
            session.scans.push(Scan {
                array_id: 0,
                scan_number: catalogue.scans[scan.0 as usize]
                    .number
                    .ok_or_else(|| refuse("the scan name is not a CASA scan number"))?,
                observation_id: entry.observation.0 as i32,
                field_id: field,
                spectral_window_id: entry.window.0 as usize,
                polarization_id: entry.window.0 as usize,
                data_description_id: entry.window.0 as usize,
                phase_center_rad: phase,
                pointing_rad: phase,
                rows: ScanRows::OnDisk(row..row + rows),
            });
            addresses.push(StoredScan {
                partition: id,
                times: TimeSelection::Within(TimeRange::of_grid(&grid, start..start + len)),
                first_acquisition: row as u64,
            });
            row += rows;
            opened.scan_times_s.push([times[0], times[len - 1]]);
            opened.integration_times_s.push(times);
            start += len;
        }
    }
    session.opened = Some(opened);
    Ok(addresses)
}

fn restore_axes(session: &mut Simulator, source: &dyn StoredObservation) -> SimulatorResult<()> {
    let catalogue = source.catalogue();
    let metres = Unit::new("m").expect("metres");
    session.antennas = catalogue
        .antennas
        .iter()
        .map(|antenna| {
            Ok(Antenna {
                name: antenna.name.clone(),
                station: antenna.station.clone(),
                mount: antenna.mount.clone(),
                diameter_m: antenna
                    .dish_diameter
                    .get_value_in(&metres)
                    .map_err(storage)?,
                position_itrf_m: antenna.position.as_itrf(),
            })
        })
        .collect::<SimulatorResult<_>>()?;
    session.fields = catalogue
        .fields
        .iter()
        .map(|field| {
            if field.ephemeris.is_some() || field.phase_centre.refer() != DirectionRef::J2000 {
                return Err(refuse("the field is not fixed in J2000"));
            }
            Ok(Field {
                name: field.name.clone(),
                code: field.code.clone().unwrap_or_default(),
                direction_rad: session.j2000_rad(&field.phase_centre, "the stored field")?,
                polynomial: false,
                distance_m: 0.0,
                source_time_s: 0.0,
                rest_frequency_hz: None,
            })
        })
        .collect::<SimulatorResult<_>>()?;
    session.observations = catalogue
        .observations
        .iter()
        .map(|observation| Observation {
            telescope: observation.telescope.clone(),
            observer: observation.observers.join(", "),
            project: observation.project.clone(),
            time_range_s: observation.time_range.as_ref().map_or([0.; 2], |extent| {
                extent
                    .each_ref()
                    .map(|epoch| epoch.value().as_mjd() * 86_400.0)
            }),
        })
        .collect();
    if let Some(observation) = session.observations.first() {
        session.telescope.clone_from(&observation.telescope);
    }
    let mut correlations = Vec::with_capacity(catalogue.windows.len());
    let mut descriptions = Vec::with_capacity(catalogue.windows.len());
    for (id, window) in catalogue.windows.iter().enumerate() {
        let mut partitions = catalogue
            .partitions
            .iter()
            .filter(|p| p.window.0 as usize == id);
        let entry = partitions
            .next()
            .ok_or_else(|| refuse("there is no partition for a spectral window"))?;
        if partitions.any(|part| {
            entry.frequencies_hz != part.frequencies_hz
                || entry.channel_widths_hz != part.channel_widths_hz
                || entry.frequency_frame != part.frequency_frame
                || entry.correlations != part.correlations
        }) {
            return Err(refuse(
                "one spectral window has different stored visibility axes",
            ));
        }
        let codes = entry
            .correlations
            .iter()
            .map(|c| c.casacore_code())
            .collect::<Vec<_>>();
        descriptions.push(DataDescription {
            window: id,
            polarization: id,
        });
        correlations.push(codes.clone());
        session.spectral_windows.push(SpectralWindow {
            stored_frequencies: Some(Arc::new(Admitted {
                value: entry.frequencies_hz.clone(),
                reservation: Reservation::none(),
            })),
            name: window.name.clone(),
            channel_count: entry.frequencies_hz.len(),
            start_frequency_hz: entry.frequencies_hz[0],
            channel_width_hz: entry.channel_widths_hz[0],
            reference_frequency_hz: window
                .reference_frequency
                .as_ref()
                .map_or(entry.frequencies_hz[0], |value| value.hz()),
            total_bandwidth_hz: window
                .total_bandwidth_hz
                .unwrap_or_else(|| entry.channel_widths_hz.iter().sum()),
            frame: entry.frequency_frame,
            correlations: codes,
        });
    }
    session.polarizations = Arc::new(correlations);
    session.data_descriptions = Arc::new(descriptions);
    session.feeds_set = true;
    Ok(())
}

/// Plan a bounded zero-UVW and occupancy read of one dish partition.
pub(crate) fn plan_dish_noise_read(
    source: &Msv4Observation,
    partition: PartitionId,
    available: usize,
) -> SimulatorResult<(AccessRequest, Estimate, usize)> {
    let entry = source.catalogue().partition(partition);
    let mut request = request(vec![partition]);
    request.roles.weights = true;
    request.roles.uvw = true;
    request.channels.end = entry.frequencies_hz.len();
    let one_time = request.roles.time_bytes(0).saturating_add(
        request
            .roles
            .sample_bytes(request.channels.len(), entry.correlations.len(), true, 0)
            .saturating_mul(entry.baselines.len()),
    );
    let decode = source.payload_decode_bytes(&request).map_err(storage)?;
    request.batch_bytes = available
        .saturating_sub(decode)
        .min(TARGET_BATCH_BYTES)
        .max(one_time);
    let estimate = source.estimate(&request).map_err(storage)?;
    Ok((request, estimate, decode))
}

fn request(partitions: Vec<PartitionId>) -> AccessRequest {
    AccessRequest {
        partitions,
        data_group: "base".into(),
        roles: Roles {
            values: false,
            flags: false,
            weights: false,
            uvw: false,
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: false,
        },
        weights: WeightRequest::Stored,
        channels: 0..1,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: 1024,
    }
}

fn refuse(reason: &str) -> SimulatorError {
    SimulatorError::not_yet_implemented(format!("openfromms on MSv4: {reason} (#1055)"))
}

fn storage(error: impl std::fmt::Display) -> SimulatorError {
    SimulatorError::raised(format!("openfromms observation: {error}"))
}
