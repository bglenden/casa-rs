// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reconstruct append bookkeeping from an opened MS; keep its stored cells.
use super::*;
use crate::SessionResources;
use crate::session::feeds::Feed;
use crate::session::observe::{PlannedRows, ScanRows, StateSpec};
use casa_core::ArrayValue;
use casa_imaging_runtime::{Admission, Demand, Reservation, admit, free_memory};
use casa_ms::observation_io::{
    Msv2PackedGeneration, ObservationError,
    creation::{Msv2EncodedAppend, msv2_streamed_append},
};

fn reserve_append(
    resources: SessionResources,
) -> impl Fn(&'static str, usize) -> Result<Reservation, ObservationError> + Clone + Send + Sync + 'static
{
    move |phase, bytes| {
        admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase,
                memory: bytes as u64,
            },
        )
        .map_err(|error| ObservationError::Storage(Box::new(error)))
    }
}

fn append_storage_error(error: ObservationError) -> SimulatorError {
    match error {
        ObservationError::Storage(source) => match source.downcast::<Admission>() {
            Ok(admission) => SimulatorError::admission(*admission),
            Err(source) => SimulatorError::raised(source.to_string()),
        },
        other => SimulatorError::raised(other.to_string()),
    }
}

impl Simulator {
    /// Evaluate cell-dependent selection against the current logical MS.
    /// A private stage reuses the existing writer when DATA steps are pending;
    /// the original input and deferred DATA plan remain unchanged.
    pub(in crate::session) fn with_selection_ms<T>(
        &self,
        computed: bool,
        read: impl FnOnce(&MeasurementSet) -> SimulatorResult<T>,
    ) -> SimulatorResult<T> {
        let resources = &self.options.resources;
        let _opening = casa_imaging_runtime::admit(
            resources.host(),
            resources.policy(),
            &casa_imaging_runtime::Demand {
                phase: "reading simulator selection metadata",
                memory: (self.data_descriptions.len() as u64)
                    .saturating_mul(128)
                    .saturating_add(256 << 10),
            },
        )
        .map_err(SimulatorError::admission)?;
        let planned = self.scans.iter().any(|scan| scan.planned().is_some());
        if self.opened.is_some() && !planned && (!computed || self.data_plan.is_empty()) {
            let ms = MeasurementSet::open(self.path()).map_err(read_error("selection"))?;
            return read(&ms);
        }
        let memory = casa_imaging_runtime::admit(
            resources.host(),
            resources.policy(),
            &casa_imaging_runtime::Demand {
                phase: "previewing pending simulator DATA for selection",
                memory: self.copied_metadata_bytes().saturating_add(256 << 10),
            },
        )
        .map_err(SimulatorError::admission)?;
        let parent = self
            .path()
            .parent()
            .ok_or_else(|| SimulatorError::raised("MS has no parent directory"))?;
        let scratch = tempfile::Builder::new()
            .prefix(".simulation-selection-")
            .tempdir_in(parent)
            .map_err(|error| SimulatorError::raised(error.to_string()))?;
        let path = scratch.path().join("preview.ms");
        let mut preview = self.append_context(&path);
        preview.scans = self.scans.clone();
        preview.opened = self.opened.clone();
        preview.noise_row_offset = self.noise_row_offset;
        preview.scan_memory = Some(memory);
        if self.opened.is_some() {
            msv2_streamed_append::copy_tree(self.path(), &path).map_err(append_storage_error)?;
            if planned {
                preview.append_existing()?;
            } else {
                crate::write::patch_measurement_set(&preview)?;
            }
        } else {
            crate::write::write_measurement_set(&preview)?;
        }
        let ms = MeasurementSet::open(&path).map_err(read_error("selection preview"))?;
        read(&ms)
    }

    pub(in crate::session) fn copied_metadata_bytes(&self) -> u64 {
        let mut bytes = self.data_plan.cloned_bytes() + self.scans.len() * size_of::<Scan>();
        if let Some(opened) = &self.opened {
            bytes += opened.scan_times_s.len() * size_of::<[f64; 2]>()
                + opened.integration_times_s.len() * size_of::<Vec<f64>>()
                + opened
                    .integration_times_s
                    .iter()
                    .map(|times| times.len() * 8)
                    .sum::<usize>();
        }
        bytes += std::mem::size_of_val(self.antennas.as_slice())
            + self
                .antennas
                .iter()
                .map(|antenna| antenna.name.len() + antenna.station.len() + antenna.mount.len())
                .sum::<usize>();
        bytes += std::mem::size_of_val(self.fields.as_slice())
            + self
                .fields
                .iter()
                .map(|field| field.name.len() + field.code.len())
                .sum::<usize>();
        bytes += std::mem::size_of_val(self.feeds.as_slice());
        bytes += std::mem::size_of_val(self.spectral_windows.as_slice())
            + self
                .spectral_windows
                .iter()
                .map(|window| window.name.len() + window.correlations.len() * 4)
                .sum::<usize>();
        bytes += std::mem::size_of_val(self.observations.as_slice())
            + self
                .observations
                .iter()
                .map(|observation| {
                    observation.telescope.len()
                        + observation.observer.len()
                        + observation.project.len()
                })
                .sum::<usize>();
        bytes += std::mem::size_of_val(self.states.as_slice())
            + self
                .states
                .iter()
                .map(|state| state.obs_mode.len())
                .sum::<usize>();
        bytes as u64 + 16 * 1024
    }
    pub(in crate::session) fn prepare_existing_append(&mut self) -> SimulatorResult<()> {
        if self.opened.is_none() || !self.feeds.is_empty() {
            return Ok(());
        }
        let resources = &self.options.resources;
        let _reading = casa_imaging_runtime::admit(
            resources.host(),
            resources.policy(),
            &casa_imaging_runtime::Demand {
                phase: "reading stored simulation append metadata",
                memory: (self.data_descriptions.len() as u64)
                    .saturating_mul(128)
                    .saturating_add(256 << 10),
            },
        )
        .map_err(SimulatorError::admission)?;
        let path = self.path().to_path_buf();
        let generation = self
            .packed_generation
            .as_mut()
            .and_then(|value| value.as_mut().ok());
        let held = Msv2PackedGeneration::open_append_metadata(&path, generation)
            .map_err(|error| SimulatorError::raised(format!("read append metadata: {error}")))?;
        let ms = held.measurement_set();
        let table = ms.feed().map_err(read_error("FEED"))?;
        let mut feeds = Vec::with_capacity(table.row_count());
        for row in 0..table.row_count() {
            let ArrayValue::Float64(offset) = table
                .array(row, "BEAM_OFFSET")
                .map_err(read_error("FEED"))?
            else {
                return Err(SimulatorError::raised("FEED BEAM_OFFSET is not real"));
            };
            let ArrayValue::String(polarization) = table
                .array(row, "POLARIZATION_TYPE")
                .map_err(read_error("FEED"))?
            else {
                return Err(SimulatorError::raised(
                    "FEED POLARIZATION_TYPE is not a string array",
                ));
            };
            if offset.shape() != [2, 2] || polarization.len() != 2 {
                return Err(SimulatorError::raised("append requires two-receptor feeds"));
            }
            let receptor = |index| match polarization[[index]].as_str() {
                "X" => Ok("X"),
                "Y" => Ok("Y"),
                "R" => Ok("R"),
                "L" => Ok("L"),
                _ => Err(SimulatorError::raised("unrecognized feed receptor")),
            };
            feeds.push(Feed {
                antenna_id: table.i32(row, "ANTENNA_ID").map_err(read_error("FEED"))?,
                feed_id: table.i32(row, "FEED_ID").map_err(read_error("FEED"))?,
                offset_rad: [offset[[0, 0]], offset[[1, 0]]],
                polarization: [receptor(0)?, receptor(1)?],
            });
        }
        let table = ms.state().map_err(read_error("STATE"))?;
        let states = (0..table.row_count())
            .map(|row| {
                Ok(StateSpec {
                    sig: table.bool(row, "SIG").map_err(read_error("STATE"))?,
                    reference: table.bool(row, "REF").map_err(read_error("STATE"))?,
                    cal: table.f64(row, "CAL").map_err(read_error("STATE"))?,
                    load: table.f64(row, "LOAD").map_err(read_error("STATE"))?,
                    sub_scan: table.i32(row, "SUB_SCAN").map_err(read_error("STATE"))?,
                    obs_mode: table.string(row, "OBS_MODE").map_err(read_error("STATE"))?,
                })
            })
            .collect::<SimulatorResult<Vec<_>>>()?;
        // The stored FEED table may be feed-major; observe's internal layout
        // is antenna-major. Keep physical table rows untouched on append.
        feeds.sort_by_key(|feed| (feed.antenna_id, feed.feed_id));
        self.feeds = feeds;
        self.states = states;
        let main = ms
            .main_table()
            .column_accessor("ARRAY_ID")
            .map_err(|e| SimulatorError::raised(e.to_string()))?;
        let mut maximum = None;
        for first in (0..ms.row_count()).step_by(512) {
            let rows: Vec<_> = (first..ms.row_count().min(first + 512)).collect();
            for value in main
                .scalar_cells_owned_for_rows(&rows)
                .map_err(|e| SimulatorError::raised(e.to_string()))?
                .into_iter()
                .flatten()
            {
                if let casa_core::ScalarValue::Int32(value) = value {
                    maximum = Some(maximum.map_or(value, |old: i32| old.max(value)));
                }
            }
        }
        self.existing_array_id = maximum.unwrap_or(0);
        Ok(())
    }

    /// Render the new geometry and use the existing patch engine for all DATA steps.
    pub(in crate::session) fn append_existing(&self) -> SimulatorResult<()> {
        let parent = self
            .path()
            .parent()
            .ok_or_else(|| SimulatorError::raised("MS has no parent directory"))?;
        let scratch = tempfile::Builder::new()
            .prefix(".simulation-append-")
            .tempdir_in(parent)
            .map_err(|e| SimulatorError::raised(e.to_string()))?;
        let old_scans = self
            .scans
            .iter()
            .take_while(|scan| scan.on_disk().is_some())
            .count();
        let resources = &self.options.resources;
        let _metadata_memory = casa_imaging_runtime::admit(
            resources.host(),
            resources.policy(),
            &casa_imaging_runtime::Demand {
                phase: "copying stored simulation integration metadata",
                memory: self
                    .scan_memory
                    .as_ref()
                    .map_or(0, |memory| memory.memory())
                    .saturating_add((self.scans.len() - old_scans) as u64 * 256)
                    .saturating_add(256 << 10),
            },
        )
        .map_err(SimulatorError::admission)?;
        if self.data_plan.is_empty()
            && old_scans + 1 == self.scans.len()
            && self.append_encoded(scratch.path(), old_scans)?
        {
            return Ok(());
        }
        let mut segment = self.append_segment(&scratch.path().join("segment.ms"), old_scans)?;
        let steps = std::mem::take(&mut segment.data_plan);
        crate::write::write_measurement_set(&segment)?;
        segment.add_append_scratch(self.opened.as_ref().expect("opened input"))?;
        let mut first = 0;
        let mut times = Vec::with_capacity(segment.scans.len());
        for scan in &mut segment.scans {
            let count = scan.row_count();
            let integration_times: Vec<_> = scan
                .planned()
                .expect("segment geometry")
                .integration_times_s()
                .collect();
            times.push(integration_times);
            scan.rows = ScanRows::OnDisk(first..first + count);
            first += count;
        }
        segment.opened = Some(OpenedMs {
            acquisitions: Default::default(),
            model_data: self.opened.as_ref().expect("opened").model_data,
            corrected_data: self.opened.as_ref().expect("opened").corrected_data,
            scan_times_s: times
                .iter()
                .map(|times| {
                    [
                        times.first().copied().unwrap_or(0.),
                        times.last().copied().unwrap_or(0.),
                    ]
                })
                .collect(),
            integration_times_s: times,
        });
        segment.data_plan = steps;
        crate::write::patch_measurement_set(&segment)?;
        let segment_path = segment.path().to_path_buf();
        drop(segment);

        let replacement = casa_ms::observation_io::creation::Replacement::hold(self.path())
            .map_err(|e| SimulatorError::raised(e.to_string()))?;
        let stored = if self.data_plan.is_empty() {
            self.path().to_path_buf()
        } else {
            let copied = scratch.path().join("old.ms");
            msv2_streamed_append::copy_tree(self.path(), &copied).map_err(append_storage_error)?;
            let mut old = self.append_context(&copied);
            old.scans = self.scans[..old_scans].to_vec();
            old.opened = self.opened.clone();
            old.noise_row_offset = 0;
            crate::write::patch_measurement_set(&old)?;
            copied
        };
        let output = scratch.path().join("merged.ms");
        msv2_streamed_append::merge(
            &stored,
            &segment_path,
            &output,
            reserve_append(self.options.resources),
        )
        .map_err(append_storage_error)?;
        replacement
            .publish(&output)
            .map_err(|e| SimulatorError::raised(e.to_string()))?;
        Ok(())
    }

    fn append_encoded(&self, stage: &Path, old_scans: usize) -> SimulatorResult<bool> {
        let opened = self.opened.as_ref().expect("append opened input");
        let scratch = [opened.model_data, opened.corrected_data];
        let Some(generation) = &self.packed_generation else {
            return Ok(false);
        };
        let generation = generation
            .as_ref()
            .map_err(|e| SimulatorError::raised(e.to_string()))?;
        let error =
            |e: casa_ms::observation_io::ObservationError| SimulatorError::raised(e.to_string());
        let resources = &self.options.resources;
        let Some(opening_bytes) = Msv2EncodedAppend::opening_bytes(self.path()).map_err(error)?
        else {
            return Ok(false);
        };
        let Ok(_opening) = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "opening the native simulator append",
                memory: opening_bytes as u64,
            },
        ) else {
            return Ok(false);
        };
        let rows = self.scans[..old_scans].iter().map(Scan::row_count).sum();
        let Some(append) = Msv2EncodedAppend::open(
            self.path(),
            rows,
            generation,
            self.observations.len(),
            self.states.len(),
            scratch,
            opening_bytes,
        )
        .map_err(error)?
        else {
            return Ok(false);
        };
        let target_memory = append.target_workspace_bytes().map_err(error)? as u64;
        let known_donor =
            Msv2EncodedAppend::minimum_donor_row_bytes(self.scans[old_scans].row_count());
        if target_memory.saturating_add(known_donor as u64)
            > free_memory(resources.host(), resources.policy())
        {
            // Stage only when the old metadata and the donor records fit.
            // The streamed append handles larger layouts.
            return Ok(false);
        }
        let path = stage.join("encoded.ms");
        let segment = self.append_segment(&path, old_scans)?;
        crate::write::mixed::write(&segment, scratch)?;
        drop(segment);
        let donor_memory = append.donor_workspace_bytes(&path).map_err(error)? as u64;
        let memory = target_memory.saturating_add(donor_memory);
        let Ok(_staging) = admit(
            resources.host(),
            resources.policy(),
            &Demand {
                phase: "staging the native simulator append",
                memory,
            },
        ) else {
            // A donor can make the prepared edit larger than the caller
            // can hold, even when its old geometry alone fit.
            return Ok(false);
        };
        let used = append.append(&path).map_err(error)?;
        tracing::debug!(used, "simulation encoded native append");
        Ok(used)
    }

    pub(in crate::session) fn append_context(&self, path: &Path) -> Self {
        let mut segment = Self::open(path, self.options.clone());
        macro_rules! copied { ($($field:ident),+) => { $(segment.$field.clone_from(&self.$field);)+ }; }
        copied!(
            telescope,
            antennas,
            feeds,
            feeds_set,
            spectral_windows,
            polarizations,
            data_descriptions,
            description_memory,
            fields,
            times,
            elevation_limit_rad,
            shadow_fraction_limit,
            autocorrelation_weight,
            observations,
            states,
            padding,
            w_projection_planes,
            mosaic,
            single_dish,
            voltage_pattern,
            voltage_pattern_table,
            squint,
            beam_angle_increment_rad,
            data_plan
        );
        segment
    }

    fn append_segment(&self, path: &Path, old: usize) -> SimulatorResult<Self> {
        let mut segment = self.append_context(path);
        segment.scans = self.scans.clone();
        let mut empty: PlannedRows = self
            .scans
            .get(old)
            .and_then(|s| s.planned())
            .ok_or_else(|| SimulatorError::raised("append has no planned scan"))?
            .clone();
        empty.integration_count = 0;
        for scan in &mut segment.scans[..old] {
            scan.rows = ScanRows::Planned(empty.clone());
        }
        segment.noise_row_offset = self.scans[..old].iter().map(|s| s.row_count() as u64).sum();
        Ok(segment)
    }

    fn add_append_scratch(&self, original: &OpenedMs) -> SimulatorResult<()> {
        if !original.model_data && !original.corrected_data {
            return Ok(());
        }
        let shape = self
            .scans
            .iter()
            .find(|scan| scan.row_count() > 0)
            .map(|scan| {
                [
                    self.correlations_for_scan(scan).len(),
                    self.spectral_windows[scan.spectral_window_id].channel_count,
                ]
            })
            .ok_or_else(|| SimulatorError::raised("appended MS has no shape"))?;
        msv2_streamed_append::initialize_scratch(
            self.path(),
            [original.model_data, original.corrected_data],
            &shape,
            reserve_append(self.options.resources),
        )
        .map_err(append_storage_error)
    }
}
