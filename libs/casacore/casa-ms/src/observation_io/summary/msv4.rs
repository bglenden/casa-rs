// SPDX-License-Identifier: LGPL-3.0-or-later
//! Acquisitions and scalar summary identities of a held MSv4 base group.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::ops::Range;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use casa_core::measures::MjdHighPrec;
use casa_core::memory::btree_node_bytes;
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldId, FieldSelection, Grouping,
    PartitionId, ReadEvent, Roles, TimeRuns, TimeSelection, VisibilityBatch, WeightRequest,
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
use crate::selection::parser::{AbsoluteTimeComparison, resolve_absolute_time_comparison};
use crate::selection::syntax::parse_numeric_id_ranges;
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
        let selection_bytes = if options.has_selection() {
            let ranges = [options.scan.as_deref(), options.spw.as_deref()]
                .into_iter()
                .flatten()
                .fold(0_usize, |bytes, selector| {
                    let terms = selector.bytes().filter(|&byte| byte == b',').count() + 1;
                    bytes
                        .saturating_add(terms.saturating_mul(4 * size_of::<(i32, i32)>()))
                        .saturating_add(selector.len().saturating_mul(2))
                });
            // Time runs may alternate and coexist with the estimates and
            // the temporary list of blocks computed at bind.
            let time_runs =
                if options.field.is_some() || options.scan.is_some() || options.timerange.is_some()
                {
                    integrations.saturating_mul(6 * size_of::<Range<usize>>())
                } else {
                    0
                };
            ranges
                .saturating_add(
                    options
                        .timerange
                        .as_ref()
                        .map_or(0, String::len)
                        .saturating_mul(2),
                )
                .saturating_add(
                    options
                        .field
                        .as_ref()
                        .map_or(0, String::len)
                        .saturating_mul(2),
                )
                .saturating_add(time_runs)
        } else {
            0
        };
        let fixed = fixed.saturating_add(selection_bytes);
        grant(fixed, self.budget)?;
        let selection = options
            .has_selection()
            .then(|| SummarySelection::resolve(catalogue, options))
            .transpose()?;
        let (metadata, indices) = catalogue_subtables(&observation)?;
        let (usage, rows) = self.acquire_partitions(
            &observation,
            indices,
            integrations,
            fixed,
            selection.as_ref(),
        )?;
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
        selection: Option<&SummarySelection<'_>>,
    ) -> Result<(MainUsage, ScanRows), ObservationError> {
        let mut usage = MainUsage {
            // Empty MSv4 occupancy contributes no fields, antennas or windows.
            selection_applied: true,
            ..MainUsage::default()
        };
        let mut rows = ScanRows::with_capacity(integrations);
        let integration_selection = selection.filter(|selection| selection.filters_integrations());
        for (partition, (window, description)) in indices.into_iter().enumerate() {
            // Keep the full-catalogue IDs and skip payload reads for
            // excluded windows.
            if selection.is_some_and(|selection| !matches_number(&selection.windows, window)) {
                continue;
            }
            let id = PartitionId(partition as u32);
            let selected_times =
                integration_selection.map(|selection| selection.times(observation, id));
            if selected_times.as_ref().is_some_and(TimeRuns::is_empty) {
                continue;
            }
            let request = request(observation, id, fixed, self.budget)?;
            let mut source = observation.bind_held_summary(&request, selected_times)?;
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

#[derive(Clone, Copy)]
enum Field<'a> {
    All,
    Id(FieldId),
    Name(&'a str),
}

struct SummarySelection<'a> {
    field: Field<'a>,
    scans: Vec<(i32, i32)>,
    windows: Vec<(i32, i32)>,
    time: Option<AbsoluteTimeComparison>,
}

impl<'a> SummarySelection<'a> {
    fn resolve(
        catalogue: &Catalogue,
        options: &'a ListObsOptions,
    ) -> Result<Self, PlainSummaryError> {
        let error = |parameter, reason| PlainSummaryError::Selector { parameter, reason };
        if !options.selectdata {
            return Err(error(
                "selectdata",
                "selectdata=false cannot be combined with selection options".into(),
            ));
        }
        let text = options.field.as_deref().unwrap_or("").trim();
        let field = if text.is_empty() {
            Field::All
        } else if text.bytes().all(|byte| byte.is_ascii_digit()) {
            let id = text
                .parse::<u32>()
                .ok()
                .filter(|&id| (id as usize) < catalogue.fields.len())
                .ok_or_else(|| {
                    error(
                        "field",
                        format!("MSv4 summary catalogue has no field ID {text}"),
                    )
                })?;
            Field::Id(FieldId(id))
        } else {
            if text.contains([
                ',', '*', '?', '/', '"', '\'', '~', '<', '>', '(', ')', '[', ']',
            ]) {
                return Err(error(
                    "field",
                    "MSv4 summary field selection requires one literal field name or catalogue ID"
                        .into(),
                ));
            }
            let (mut exact, mut alias, mut ambiguous_alias) = (false, None, false);
            for (id, field) in catalogue.fields.iter().enumerate() {
                let name = field.name.trim();
                exact |= name == text;
                if xradio_field_base(name) == Some(text) {
                    ambiguous_alias |= alias.replace(FieldId(id as u32)).is_some();
                }
            }
            if exact && alias.is_some() {
                return Err(error(
                    "field",
                    format!(
                        "field {text:?} matches both a stored MSv4 name and another field's XRADIO name without its numeric suffix"
                    ),
                ));
            }
            if ambiguous_alias {
                return Err(error(
                    "field",
                    format!(
                        "field {text:?} is an ambiguous XRADIO alias for multiple MSv4 fields; use a stored field name or catalogue ID"
                    ),
                ));
            }
            if exact {
                Field::Name(text)
            } else {
                Field::Id(alias.ok_or_else(|| {
                    error(
                        "field",
                        format!("field selector {text:?} did not match any existing MSv4 fields"),
                    )
                })?)
            }
        };
        let scans = parse_numeric_id_ranges(options.scan.as_deref().unwrap_or(""), "scan")
            .map_err(|source| error("scan", source.to_string()))?;
        let windows = if let Some(text) = options.spw.as_deref() {
            if text.contains(':') {
                return Err(error(
                    "spw",
                    "channel qualifiers are unavailable in an MSv4 summary; use whole spectral-window IDs".into(),
                ));
            }
            let ranges = parse_numeric_id_ranges(text, "spw")
                .map_err(|source| error("spw", source.to_string()))?;
            if ranges.is_empty() {
                return Err(error("spw", "spw selector was empty".into()));
            }
            ranges
        } else {
            Vec::new()
        };
        let time = options
            .timerange
            .as_deref()
            .map(resolve_absolute_time_comparison)
            .transpose()
            .map_err(|source| error("timerange", source.to_string()))?;
        Ok(Self {
            field,
            scans,
            windows,
            time,
        })
    }

    fn filters_integrations(&self) -> bool {
        !matches!(self.field, Field::All) || !self.scans.is_empty() || self.time.is_some()
    }

    fn times(&self, observation: &Msv4Observation, partition: PartitionId) -> TimeRuns {
        let catalogue = observation.catalogue();
        let (fields, scans) = observation
            .calibration_fields_and_scans(partition)
            .expect("base arrays checked by planning");
        let time_selection = self.time.map(|comparison| {
            let entry = catalogue.partition(partition);
            // The base reader admits UTC Unix time only. Use the same UTC
            // MJD seconds as the reported integration centres.
            let origin_mjd_s = entry.time_origin.as_mjd() * 86_400.0;
            let offsets = observation
                .time_offsets_s(partition)
                .expect("known partition");
            (comparison, origin_mjd_s, offsets)
        });
        TimeRuns::matching(0..fields.len(), |time| {
            let field = fields[time];
            let field_matches = match self.field {
                Field::All => true,
                Field::Id(id) => field == id,
                Field::Name(text) => catalogue.fields[field.0 as usize].name.trim() == text,
            };
            field_matches
                && matches_number(
                    &self.scans,
                    catalogue.scans[scans[time].0 as usize]
                        .number
                        .expect("scan numbers checked by planning"),
                )
                && time_selection.is_none_or(|(comparison, origin, offsets)| {
                    comparison.holds(origin + offsets[time])
                })
        })
    }
}

/// The numeric parser returns sorted, disjoint inclusive ranges. Empty
/// ranges leave this axis unfiltered.
fn matches_number(ranges: &[(i32, i32)], number: i32) -> bool {
    ranges.is_empty()
        || ranges
            .get(ranges.partition_point(|&(_, end)| end < number))
            .is_some_and(|&(start, _)| start <= number)
}

/// XRADIO's MSv2 converter appends the FIELD_ID in canonical decimal form.
fn xradio_field_base(name: &str) -> Option<&str> {
    let (base, suffix) = name.rsplit_once('_')?;
    let canonical = (suffix == "0" || !suffix.starts_with('0'))
        && suffix.bytes().all(|byte| byte.is_ascii_digit())
        && suffix.parse::<u32>().is_ok();
    canonical.then_some(base)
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
