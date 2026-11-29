// SPDX-License-Identifier: LGPL-3.0-or-later
//! Acquisitions and scalar summary identities of a held MSv4 base group.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use casa_core::measures::MjdHighPrec;
use casa_core::memory::btree_node_bytes;
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldSelection, Grouping,
    PartitionId, ReadEvent, Roles, TimeSelection, VisibilityBatch, WeightRequest,
};
use ndarray::Axis;

use super::{
    ListObsOptions, ListObsSummary, ObservationError, PlainSummaryError, ScanRow, ScanRows,
};
use crate::TARGET_BATCH_BYTES;
use crate::listobs::{MainUsage, ScanSummary};
use crate::observation_io::creation::{catalogue_subtables, default_memory_bytes, subtables_bytes};
use crate::observation_io::update::storage;
use crate::observation_io::{Msv4Observation, has_finite_weight};
use crate::subtables::MetadataDirection;

const UNAVAILABLE_ARRAY: i32 = -1;

pub(super) fn summarize(
    path: &Path,
    options: &ListObsOptions,
) -> Result<ListObsSummary, PlainSummaryError> {
    Msv4SummarySource::bind(path)?
        .summarize(options, false)
        .map(|(summary, _)| summary)
}

/// A read-only MSv4 base-group summary source tied to the directory
/// generation opened by the caller. Each summary loads the base catalogue
/// and reads payload objects through the reader bound for that call.
pub struct Msv4SummarySource {
    path: PathBuf,
    directory: File,
    generation: (u64, u64, i64, i64),
    budget: usize,
}

impl Msv4SummarySource {
    /// Bind the current processing set and validate its base-group catalogue.
    /// # Errors
    /// The store is unreadable, cannot supply the base group, changes during
    /// opening, or its catalogue exceeds the opening budget.
    pub fn open(path: &Path) -> Result<Self, ObservationError> {
        let source = Self::bind(path)?;
        source.open_base()?;
        Ok(source)
    }

    fn bind(path: &Path) -> Result<Self, ObservationError> {
        let budget = default_memory_bytes()?;
        let directory = casa_tables::publication::open_directory_identity(path).map_err(storage)?;
        let generation = directory_generation(&directory.metadata().map_err(storage)?);
        Ok(Self {
            path: path.to_path_buf(),
            directory,
            generation,
            budget,
        })
    }

    fn open_base(&self) -> Result<Msv4Observation, ObservationError> {
        self.verify_generation()?;
        Msv4Observation::open_summary_base(&self.path, &self.directory, &mut |bytes| {
            grant(bytes, self.budget)
        })
    }

    /// Summarize the unselected base group in the CASA MS tool's grouping.
    /// Returns one direction measure for each displayed field.
    /// # Errors
    /// A required summary feature is unavailable, the source generation
    /// changed, or the caller's scan record could not distinguish sessions.
    pub fn tool_summary(
        &self,
    ) -> Result<(ListObsSummary, Vec<MetadataDirection>), PlainSummaryError> {
        let options = ListObsOptions {
            verbose: false,
            ..ListObsOptions::default()
        };
        let result = self.summarize(&options, true)?;
        // The CASA tool record addresses a scan by number alone, so it
        // cannot carry the same number from two different sessions.
        let mut sessions = BTreeMap::new();
        for scan in &result.0.scans {
            if sessions
                .insert(scan.scan_number, scan.observation_id)
                .is_some_and(|session| session != scan.observation_id)
            {
                return Err(unsupported("an occupied scan number shared by distinct MSv4 observing sessions in the MS tool summary").into());
            }
        }
        Ok(result)
    }

    fn summarize(
        &self,
        options: &ListObsOptions,
        tool_view: bool,
    ) -> Result<(ListObsSummary, Vec<MetadataDirection>), PlainSummaryError> {
        let observation = self.open_base()?;
        let catalogue = observation.catalogue();
        let (fixed, integrations) = plan(&observation, self.budget)?;
        let fixed = fixed.saturating_add(if tool_view {
            btree_node_bytes::<i32, i32>(catalogue.scans.len())
        } else {
            0
        });
        grant(fixed, self.budget)?;
        let (metadata, indices) = catalogue_subtables(&observation)?;
        let (usage, rows) = self.acquire_partitions(&observation, indices, integrations, fixed)?;
        validate_source_directions(catalogue, &usage)?;
        let (summary, directions) = ListObsSummary::from_msv4_facts(
            &self.path,
            &metadata,
            catalogue,
            options,
            tool_view,
            (usage, rows),
        )?;
        let stated: BTreeSet<_> = summary
            .sources
            .iter()
            .map(|source| source.source_id)
            .collect();
        if summary
            .fields
            .iter()
            .any(|field| field.source_id >= 0 && !stated.contains(&field.source_id))
        {
            return Err(unsupported(
                "a referenced MSv4 source without a record for the reported windows",
            )
            .into());
        }
        self.verify_generation()?;
        Ok((summary, directions))
    }

    fn acquire_partitions(
        &self,
        observation: &Msv4Observation,
        indices: Vec<(i32, i32)>,
        integrations: usize,
        fixed: usize,
    ) -> Result<(MainUsage, ScanRows), ObservationError> {
        let mut usage = MainUsage {
            // Empty MSv4 occupancy contributes no fields, antennas or windows.
            selection_applied: true,
            ..MainUsage::default()
        };
        let mut rows = ScanRows::with_capacity(integrations);
        for (partition, (_, description)) in indices.into_iter().enumerate() {
            let id = PartitionId(partition as u32);
            let request = request(observation, id, fixed, self.budget)?;
            let mut source = observation.bind_held_summary(&request)?;
            let mut buffers = BatchBuffers::with_envelope(source.estimate.peak_buffer_bytes());
            while let Some(event) = source.next(&mut buffers)? {
                if let ReadEvent::Batch(batch) = event {
                    acquire(&batch, description, &mut usage, &mut rows)?;
                }
            }
        }
        Ok((usage, rows))
    }

    fn verify_generation(&self) -> Result<(), ObservationError> {
        let current = std::fs::metadata(&self.path).map_err(storage)?;
        if directory_generation(&current) != self.generation {
            return Err(ObservationError::InvalidStore {
                reason: "the MSv4 directory changed during the summary".into(),
            });
        }
        Ok(())
    }
}

fn directory_generation(metadata: &std::fs::Metadata) -> (u64, u64, i64, i64) {
    (
        metadata.dev(),
        metadata.ino(),
        metadata.ctime(),
        metadata.ctime_nsec(),
    )
}

fn validate_source_directions(
    catalogue: &Catalogue,
    usage: &MainUsage,
) -> Result<(), ObservationError> {
    let referenced: BTreeSet<_> = usage
        .used_field_ids
        .iter()
        .filter_map(|&id| catalogue.fields[id].source)
        .collect();
    for id in referenced {
        let source = &catalogue.sources[id.0 as usize];
        if source.records.is_empty()
            || source
                .records
                .iter()
                .any(|record| record.direction.is_none())
        {
            return Err(unsupported(
                "a referenced MSv4 source without SOURCE_DIRECTION",
            ));
        }
    }
    Ok(())
}

fn unsupported(what: &'static str) -> ObservationError {
    ObservationError::Unsupported { what }
}

fn plan(observation: &Msv4Observation, budget: usize) -> Result<(usize, usize), ObservationError> {
    let catalogue = observation.catalogue();
    let metadata = subtables_bytes(catalogue);
    let resident = observation
        .held_bytes()
        .saturating_add(metadata.saturating_mul(2));
    grant(
        resident.saturating_add(btree_node_bytes::<i32, ()>(catalogue.scans.len())),
        budget,
    )?;
    let mut scan_numbers = BTreeSet::new();
    for scan in &catalogue.scans {
        let number = scan
            .number
            .ok_or_else(|| unsupported("the MSv4 summary requires decimal scan_name values"))?;
        if !scan_numbers.insert(number) {
            return Err(unsupported(
                "distinct MSv4 scan_name values map to the same summary scan number",
            ));
        }
    }
    if catalogue
        .observations
        .iter()
        .any(|session| session.release_date.is_none())
    {
        return Err(unsupported(
            "the MSv4 summary requires observation_info.release_date",
        ));
    }
    if catalogue
        .fields
        .iter()
        .any(|field| field.ephemeris.is_some())
    {
        return Err(unsupported("moving fields in the MSv4 summary"));
    }

    let mut integrations = 0_usize;
    for id in catalogue.partition_ids() {
        let (fields, _) = observation
            .calibration_fields_and_scans(id)
            .ok_or_else(|| {
                unsupported("the MSv4 summary requires a base group and scan_name in each dataset")
            })?;
        integrations = integrations.saturating_add(fields.len());
    }
    let fixed = resident.saturating_add(reduction_bytes(catalogue, integrations));
    grant(fixed, budget)?;
    Ok((fixed, integrations))
}

fn reduction_bytes(catalogue: &Catalogue, integrations: usize) -> usize {
    let longest_field = catalogue
        .fields
        .iter()
        .map(|field| field.name.len())
        .max()
        .unwrap_or(0);
    let largest_intents = catalogue
        .partitions
        .iter()
        .map(|partition| {
            partition
                .intents
                .iter()
                .map(|intent| size_of::<String>().saturating_add(intent.len()))
                .sum::<usize>()
        })
        .max()
        .unwrap_or(0);
    // Scan rows, their sort workspace and time groups overlap. Bound the
    // sets and sums per contribution even if every time becomes a subscan.
    let per_time = 2 * size_of::<ScanRow>()
        + size_of::<ScanSummary>()
        + size_of::<BTreeSet<i32>>() * 4
        + 8 * btree_node_bytes::<i32, ()>(1)
        + 2 * btree_node_bytes::<i32, (f64, usize)>(1)
        + 2 * btree_node_bytes::<String, ()>(1)
        + btree_node_bytes::<(i32, i32, i32), (f64, f64)>(1);
    integrations.saturating_mul(
        per_time
            .saturating_add(longest_field.saturating_mul(4))
            .saturating_add(largest_intents),
    )
}

fn grant(required: usize, budget: usize) -> Result<(), ObservationError> {
    if required > budget {
        Err(ObservationError::OverBudget {
            what: "the MSv4 observation summary",
            required,
            budget,
        })
    } else {
        Ok(())
    }
}

fn request(
    observation: &Msv4Observation,
    id: PartitionId,
    fixed: usize,
    budget: usize,
) -> Result<AccessRequest, ObservationError> {
    let partition = observation.catalogue().partition(id);
    let mut request = AccessRequest {
        partitions: vec![id],
        data_group: "base".into(),
        roles: Roles {
            values: false,
            flags: false,
            weights: true,
            uvw: false,
            time_centroid: false,
            interval: true,
            exposure: observation.has_exposure(id),
            scan: true,
        },
        weights: WeightRequest::Stored,
        channels: 0..partition.frequencies_hz.len(),
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let estimate = observation.estimate(&request)?;
    let one_time = estimate.partitions[0].held_bytes_per_time();
    let fixed = fixed.saturating_add(observation.summary_workspace_bytes(&request)?);
    grant(fixed.saturating_add(one_time), budget)?;
    request.batch_bytes = (budget - fixed).min(TARGET_BATCH_BYTES.max(one_time));
    Ok(request)
}

fn acquire(
    batch: &VisibilityBatch<'_>,
    description: i32,
    usage: &mut MainUsage,
    rows: &mut ScanRows,
) -> Result<(), ObservationError> {
    let invalid_time = || unsupported("nonfinite effective or elapsed time of an MSv4 acquisition");
    let entry = batch.catalogue.partition(batch.partition);
    let observation_id = entry.observation.0 as i32;
    let per_time = batch.samples_per_time();
    if per_time == 0 {
        return Ok(());
    }
    let weights = batch.group.weights.expect("weights were requested");
    let origin = MjdHighPrec::new(0.0, 0.0);
    for (index, weights) in weights.axis_chunks_iter(Axis(0), per_time).enumerate() {
        let sample = index * per_time;
        let interval_seconds = batch
            .interval_s(sample)
            .filter(|value| value.is_finite())
            .ok_or_else(invalid_time)?;
        let mut count = 0_u32;
        let mut exposure_seconds = 0.0;
        for (baseline, weights) in weights.outer_iter().enumerate() {
            if !has_finite_weight(&weights) {
                continue;
            }
            count += 1;
            let exposure = batch
                .exposure_s(sample + baseline)
                .unwrap_or(interval_seconds);
            if !exposure.is_finite() {
                return Err(invalid_time());
            }
            exposure_seconds += exposure;
            let endpoints = batch.baselines[baseline];
            usage.used_antenna_ids.insert(endpoints.antenna1.0 as usize);
            usage.used_antenna_ids.insert(endpoints.antenna2.0 as usize);
        }
        if count == 0 {
            continue;
        }
        let time = batch.time.seconds_since(index, origin);
        if !time.is_finite() {
            return Err(unsupported("a nonfinite timestamp of an MSv4 acquisition"));
        }
        let scan = batch.scan(sample).expect("scan was requested");
        let scan_number = batch.catalogue.scans[scan.0 as usize]
            .number
            .expect("scan numbers were checked");
        let field_id = batch.field[index].0 as i32;
        record_usage(
            usage,
            (observation_id, field_id, description),
            (time, interval_seconds),
            count as usize,
        );
        rows.push(ScanRow {
            observation_id,
            array_id: UNAVAILABLE_ARRAY,
            scan_number,
            field_id,
            description,
            intent_key: batch.partition.0 as i32,
            count,
            time,
            interval_seconds,
            exposure_seconds,
            unflagged_row_fraction: 0.0,
        });
    }
    Ok(())
}

fn record_usage(
    usage: &mut MainUsage,
    (observation, field, description): (i32, i32, i32),
    (time, interval): (f64, f64),
    count: usize,
) {
    usage.selected_row_count += count;
    usage.used_array_ids.insert(UNAVAILABLE_ARRAY);
    usage.used_observation_ids.insert(observation as usize);
    usage.used_field_ids.insert(field as usize);
    usage.used_data_description_ids.insert(description as usize);
    *usage.field_row_counts.entry(field).or_default() += count;
    let (lo, hi) = (time - interval / 2.0, time + interval / 2.0);
    usage.time_range = Some(
        usage
            .time_range
            .map_or((lo, hi), |(start, end)| (start.min(lo), end.max(hi))),
    );
}
