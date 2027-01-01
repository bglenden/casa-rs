// SPDX-License-Identifier: LGPL-3.0-or-later
//! Acquisitions and scalar summary identities of a held MSv4 base group.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::ops::{ControlFlow, Range};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use casa_core::cancellation::Cancellation;
use casa_core::measures::{EpochView, MjdHighPrec};
use casa_core::memory::btree_node_bytes;
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldId, FieldSelection, Grouping,
    OrderedBaseline, PartitionEntry, PartitionId, ReadEvent, Roles, ScanId, TimeRuns,
    TimeSelection, VisibilityBatch, WeightRequest,
};
use ndarray::{ArrayView1, Axis};

use super::uv_coverage::{UvCoverageSample, UvRead};
use super::{
    ListObsOptions, ListObsSummary, ObservationError, PlainSummaryError, ScanRow, ScanRows,
};
use crate::TARGET_BATCH_BYTES;
use crate::listobs::{MainUsage, ScanSummary};
use crate::observation_io::creation::{catalogue_subtables, default_memory_bytes, subtables_bytes};
use crate::observation_io::update::storage;
use crate::observation_io::{Msv4CatalogueSource, Msv4Observation, has_finite_weight};
use crate::selection::flagdata_lexer_prefix;
use crate::selection::parser::{AbsoluteTimeComparison, resolve_absolute_time_comparison};
use crate::selection::syntax::{
    parse_flag_summary_window_ranges, parse_numeric_id_ranges, parse_numeric_row_id_ranges,
};
use crate::subtables::MetadataDirection;

const UNAVAILABLE_ARRAY: i32 = -1;

/// Field, scan and whole-window restrictions for an MSv4 flag summary.
#[derive(Clone, Copy, Default)]
pub struct Msv4FlagSelection<'a> {
    /// One literal stored field name, XRADIO alias or catalogue ID.
    pub field: Option<&'a str>,
    /// CASA numeric scan IDs, ranges or comparisons.
    pub scan: Option<&'a str>,
    /// Whole spectral-window IDs or inclusive ranges in the report namespace.
    pub spw: Option<&'a str>,
}

impl Msv4FlagSelection<'_> {
    /// Whether a supplied restriction requires a nonempty result.
    pub fn is_selected(self) -> bool {
        self.field.is_some() || self.scan.is_some() || self.spw.is_some()
    }

    fn workspace_bytes(self) -> usize {
        // A refused term may appear in a debug-escaped diagnostic.
        let selector_text = |value: &str| value.len().saturating_mul(8).saturating_add(96);
        let ranges = |value: Option<&str>| {
            value.map_or(0, |value| {
                (value.bytes().filter(|&byte| byte == b',').count() + 1)
                    .saturating_mul(2)
                    .max(4)
                    .saturating_mul(size_of::<(i32, i32)>())
                    .saturating_add(selector_text(value))
            })
        };
        ranges(self.scan)
            .saturating_add(ranges(self.spw))
            .saturating_add(self.field.map_or(0, selector_text))
    }
}

/// The stored element flags and report identities of one acquired MSv4 row.
pub struct Msv4FlagRow<'a> {
    /// Antenna names in stored baseline order.
    pub antennas: [&'a str; 2],
    /// Whether both ends refer to the same antenna catalogue entry.
    pub autocorrelation: bool,
    /// The field's stored name.
    pub field: &'a str,
    /// Numeric scan identifier.
    pub scan: i32,
    /// Observing session identifier.
    pub observation: u32,
    /// The same displayed window identifier used by the plain summary.
    pub window: i32,
    /// MSv4 has no ARRAY_ID. The summary uses the unavailable value -1.
    pub array: i32,
    /// The names of the stored correlations, in axis order.
    pub correlations: &'a [&'static str],
    /// The number of channels in the row.
    pub channels: usize,
    /// Validated Boolean bytes in channel-major, correlation-minor order.
    pub flags: &'a [u8],
}

/// Visit acquired rows of each MSv4 base group for a read-only flag summary.
/// The stored WEIGHT is used to skip padding rows, while the counts use
/// the stored FLAG bytes even when an acquired row has a nonfinite weight.
///
/// The opening, streaming batch and bound on report entries share the local
/// observation budget. The caller bounds its retained summary and its
/// projected result from the maximum entry count and key bytes. A break
/// means cancellation and the caller must discard the partial visit.
///
/// # Errors
/// A selector is invalid, or the input lacks the required catalogue or
/// payload, changes generation during the visit, or exceeds the budget.
pub fn visit_msv4_flag_rows(
    path: &Path,
    selectors: Msv4FlagSelection<'_>,
    per_channel: bool,
    per_correlation: bool,
    cancellation: Option<&Cancellation>,
    reserve_report: impl FnOnce(usize, usize) -> usize,
    mut visit: impl FnMut(Msv4FlagRow<'_>),
) -> Result<ControlFlow<()>, PlainSummaryError> {
    let cancelled = || cancellation.is_some_and(Cancellation::is_cancelled);
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    let source = Msv4SummarySource::bind(path)?;
    let observation = source.open_base()?;
    let catalogue = observation.catalogue();
    let fixed = observation
        .held_bytes()
        .saturating_add(
            catalogue
                .windows
                .len()
                .saturating_mul(size_of::<Option<i32>>()),
        )
        .saturating_add(selectors.workspace_bytes());
    grant(fixed, source.budget)?;
    let windows = flag_summary_window_rows(catalogue)?;
    let selection = selectors
        .is_selected()
        .then(|| SummarySelection::resolve_flag_report(catalogue, selectors))
        .transpose()?;
    let window_selected = |window: i32| {
        selection
            .as_ref()
            .is_none_or(|selection| matches_number(&selection.windows, window))
    };
    let selected_windows = windows
        .iter()
        .flatten()
        .filter(|&&window| window_selected(window))
        .count();
    if selected_windows == 0
        && selection
            .as_ref()
            .is_some_and(|selection| !selection.windows.is_empty())
    {
        return Err(PlainSummaryError::Selector {
            parameter: "spw",
            reason: "No Spw ID(s) matched specifications".into(),
        });
    }
    let window_ids = |partition: &PartitionEntry| {
        windows[partition.window.0 as usize].expect("catalogue window is in use")
    };
    let partitions = catalogue
        .partitions
        .iter()
        .filter(|partition| window_selected(window_ids(partition)));
    let (entries, key_bytes) = flag_report_size(
        catalogue,
        partitions,
        selected_windows,
        per_channel,
        per_correlation,
    );
    let fixed = fixed.saturating_add(reserve_report(entries, key_bytes));
    grant(fixed, source.budget)?;
    for id in catalogue.partition_ids() {
        if cancelled() {
            return Ok(ControlFlow::Break(()));
        }
        let partition = catalogue.partition(id);
        let window = window_ids(partition);
        if !window_selected(window) {
            continue;
        }
        let mut partition_fixed = fixed;
        let selected_times =
            if let Some(selection) = selection.as_ref().filter(|s| s.filters_integrations()) {
                let times = observation.time_offsets_s(id)?.len();
                // Time runs, cursor and estimate copies, and temporary blocks.
                partition_fixed =
                    fixed.saturating_add(times.saturating_mul(6 * size_of::<Range<usize>>()));
                grant(partition_fixed, source.budget)?;
                let times = selection.times(&observation, id)?;
                if times.is_empty() {
                    continue;
                }
                Some(times)
            } else {
                None
            };
        let names_bytes = partition
            .correlations
            .len()
            .saturating_mul(size_of::<&str>());
        let request = request(
            &observation,
            id,
            partition_fixed.saturating_add(names_bytes),
            source.budget,
            ReadKind::FlagReport,
        )?;
        let names: Vec<_> = partition
            .correlations
            .iter()
            .map(|correlation| crate::stokes_name(correlation.casacore_code()))
            .collect();
        observation.visit_stored_flag_batches(&request, selected_times, |batch, raw| {
            visit_flag_batch(batch, raw, window, &names, &cancelled, &mut visit)
        })?;
    }
    if cancelled() {
        return Ok(ControlFlow::Break(()));
    }
    source.verify_generation()?;
    Ok(ControlFlow::Continue(()))
}

/// The spectral-window row order used by the plain summary's projection.
/// The report needs only the referenced window identities.
fn flag_summary_window_rows(catalogue: &Catalogue) -> Result<Vec<Option<i32>>, ObservationError> {
    let mut windows = vec![None; catalogue.windows.len()];
    for partition in &catalogue.partitions {
        windows[partition.window.0 as usize] = Some(0);
    }
    for (index, window) in windows.iter_mut().flatten().enumerate() {
        *window = i32::try_from(index)
            .map_err(|_| unsupported("too many spectral windows in the MSv4 flag summary"))?;
    }
    Ok(windows)
}

fn visit_flag_batch(
    batch: &VisibilityBatch<'_>,
    raw: &[u8],
    window: i32,
    correlations: &[&'static str],
    cancelled: &impl Fn() -> bool,
    visit: &mut impl FnMut(Msv4FlagRow<'_>),
) -> Result<bool, ObservationError> {
    let catalogue = batch.catalogue;
    let partition = catalogue.partition(batch.partition);
    let weights = batch.group.weights.expect("weights were requested");
    let cells = batch.channel_count() * correlations.len();
    if cells == 0 || raw.len() != weights.len() {
        return Err(ObservationError::InvalidStore {
            reason: "the stored FLAG and WEIGHT axes disagree in the flag summary".into(),
        });
    }
    for (sample, (flags, weights)) in raw
        .chunks_exact(cells)
        .zip(weights.outer_iter())
        .enumerate()
    {
        if cancelled() {
            return Ok(false);
        }
        if !has_finite_weight(&weights) {
            continue;
        }
        let coordinates = batch.sample(sample);
        let pair = coordinates.baseline;
        let [first, second] = [pair.antenna1, pair.antenna2]
            .map(|id| catalogue.antennas[id.0 as usize].name.as_str());
        let scan = batch.scan(sample).expect("scans were requested");
        let scan = catalogue.scans[scan.0 as usize]
            .number
            .ok_or_else(|| unsupported("a nonnumeric MSv4 scan name in the flag summary"))?;
        visit(Msv4FlagRow {
            antennas: [first, second],
            autocorrelation: pair.antenna1 == pair.antenna2,
            field: &catalogue.fields[coordinates.field.0 as usize].name,
            scan,
            observation: partition.observation.0,
            window,
            array: UNAVAILABLE_ARRAY,
            correlations,
            channels: batch.channel_count(),
            flags,
        });
    }
    Ok(true)
}

fn flag_report_size<'a>(
    catalogue: &Catalogue,
    partitions: impl Iterator<Item = &'a PartitionEntry>,
    windows: usize,
    per_channel: bool,
    per_correlation: bool,
) -> (usize, usize) {
    let mut entries = 1_usize
        .saturating_add(catalogue.antennas.len())
        .saturating_add(catalogue.fields.len())
        .saturating_add(catalogue.scans.len())
        .saturating_add(catalogue.observations.len())
        .saturating_add(windows);
    for partition in partitions {
        entries = entries
            .saturating_add(partition.correlations.len())
            .saturating_add(if per_channel {
                partition.frequencies_hz.len()
            } else {
                0
            })
            .saturating_add(if per_correlation {
                partition.correlations.len()
            } else {
                0
            });
    }
    let names = catalogue
        .antennas
        .iter()
        .map(|entry| entry.name.len())
        .chain(catalogue.fields.iter().map(|entry| entry.name.len()))
        .fold(0_usize, usize::saturating_add);
    // Numeric IDs including combined axes fit two signed 64-bit decimals
    // and the separator. Catalogue names have their own length bound.
    const NUMERIC_KEY_BYTES: usize = 2 * "-9223372036854775808".len() + 1;
    (
        entries,
        names.saturating_add(entries.saturating_mul(NUMERIC_KEY_BYTES)),
    )
}

pub(super) fn summarize(
    path: &Path,
    options: &ListObsOptions,
) -> Result<ListObsSummary, PlainSummaryError> {
    Msv4SummarySource::bind(path)?
        .summarize(options, false)
        .map(|(summary, _)| summary)
}

pub(super) fn summarize_uv(
    path: &Path,
    options: &ListObsOptions,
    uv: UvRead<'_>,
) -> Result<ListObsSummary, PlainSummaryError> {
    Msv4SummarySource::bind(path)?
        .summarize_base(options, false, Some(uv))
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

    /// Attach an independently held metadata catalogue to the caller's
    /// pathname for this processing set. It must still identify the same
    /// directory generation as the summary source.
    /// # Errors
    /// The captured directory changed, or opening the metadata catalogue
    /// cannot be admitted or read.
    pub fn catalogue_attachment(
        &self,
        name: &Path,
    ) -> Result<Msv4CatalogueSource, ObservationError> {
        self.verify_generation()?;
        let catalogue = Msv4CatalogueSource::open_matching(name.to_path_buf(), self.generation);
        self.verify_generation()?;
        catalogue
    }

    /// Open the full MSv4 observation at `name` only while its directory still
    /// matches the generation opened by this summary source.
    /// # Errors
    /// The captured directory changed, or opening the observation cannot be
    /// admitted or read.
    pub fn open_matching_observation(
        &self,
        name: &Path,
    ) -> Result<Msv4Observation, ObservationError> {
        self.verify_generation()?;
        let observation = Msv4Observation::open_granted_matching(
            name,
            &self.directory,
            &crate::observation_io::OpenOptions::default(),
            &mut |bytes| grant(bytes, self.budget),
        )?;
        self.verify_generation()?;
        Ok(observation)
    }

    /// Summarize the unselected base group in the CASA MS tool's grouping.
    /// Returns one direction measure for each displayed field.
    /// # Errors
    /// A required summary feature is unavailable, the source generation
    /// changed, or the caller's scan record could not distinguish sessions.
    pub fn tool_summary(
        &self,
    ) -> Result<(ListObsSummary, Vec<MetadataDirection>), PlainSummaryError> {
        self.casa_summary(&ListObsOptions {
            verbose: false,
            ..ListObsOptions::default()
        })
    }

    /// Summarize this observation for a CASA MS tool or task record.
    ///
    /// # Errors
    /// A requested selector or unflagged-count report is unavailable, the
    /// source changed, or distinct sessions use the same occupied scan number.
    pub fn casa_summary(
        &self,
        options: &ListObsOptions,
    ) -> Result<(ListObsSummary, Vec<MetadataDirection>), PlainSummaryError> {
        if !options.supports_plain_summary_selection() || options.listunfl {
            return Err(unsupported(
                "MSv4 listobs selectors other than field, scan, timerange and spw, or unflagged counts",
            )
            .into());
        }
        let result = self.summarize(options, true)?;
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
        self.summarize_base(options, tool_view, None)
    }

    fn summarize_base(
        &self,
        options: &ListObsOptions,
        tool_view: bool,
        uv: Option<UvRead<'_>>,
    ) -> Result<(ListObsSummary, Vec<MetadataDirection>), PlainSummaryError> {
        let observation = self.open_base()?;
        let catalogue = observation.catalogue();
        let (fixed, projection_scratch) = plan_catalogue(&observation, self.budget)?;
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
        } else {
            0
        };
        let fixed = fixed.saturating_add(selection_bytes);
        grant(fixed.saturating_add(projection_scratch), self.budget)?;
        let selection = options
            .has_selection()
            .then(|| SummarySelection::resolve(catalogue, options))
            .transpose()?;
        let (metadata, indices) = catalogue_subtables(&observation)?;
        // Use the unselected catalogue's IDs for both admission and I/O.
        let partitions = indices
            .iter()
            .enumerate()
            .filter(|(_, (window, _))| {
                selection
                    .as_ref()
                    .is_none_or(|selection| matches_number(&selection.windows, *window))
            })
            .map(|(index, &(_, description))| (PartitionId(index as u32), description));
        let summary_partitions = partitions
            .clone()
            .filter(|&(id, _)| read_kind(catalogue, id, uv.as_ref()) != ReadKind::WidthCheck);
        let integrations = summary_partitions
            .clone()
            .try_fold(0_usize, |sum, (id, _)| {
                observation
                    .time_offsets_s(id)
                    .map(|times| sum.saturating_add(times.len()))
            })?;
        let uv_bytes = if let Some(uv) = &uv {
            summary_partitions
                .clone()
                .try_fold(0_usize, |sum, (id, _)| {
                    observation.time_offsets_s(id).map(|times| {
                        sum.saturating_add(
                            times
                                .len()
                                .saturating_mul(catalogue.partition(id).baselines.len())
                                .saturating_mul(uv.retained_per_sample),
                        )
                    })
                })?
        } else {
            0
        };
        // Alternating integration selections may hold runs, estimates and
        // the temporary list of blocks at the same time.
        let time_runs = if selection
            .as_ref()
            .is_some_and(SummarySelection::filters_integrations)
        {
            integrations.saturating_mul(6 * size_of::<Range<usize>>())
        } else {
            0
        };
        let fixed = fixed
            .saturating_add(reduction_bytes(
                catalogue,
                summary_partitions.map(|(id, _)| id),
                integrations,
            ))
            .saturating_add(time_runs)
            .saturating_add(uv_bytes);
        grant(fixed, self.budget)?;
        let (usage, rows) = self.acquire_partitions(
            &observation,
            partitions,
            integrations,
            fixed,
            selection.as_ref(),
            uv,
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
        partitions: impl Iterator<Item = (PartitionId, i32)>,
        integrations: usize,
        fixed: usize,
        selection: Option<&SummarySelection<'_>>,
        mut uv: Option<UvRead<'_>>,
    ) -> Result<(MainUsage, ScanRows), PlainSummaryError> {
        let mut usage = MainUsage {
            // Empty MSv4 occupancy contributes no fields, antennas or windows.
            selection_applied: true,
            ..MainUsage::default()
        };
        let mut rows = ScanRows::with_capacity(integrations);
        let integration_selection = selection.filter(|selection| selection.filters_integrations());
        for (id, description) in partitions {
            let selected_times = integration_selection
                .map(|selection| selection.times(observation, id))
                .transpose()?;
            if selected_times.as_ref().is_some_and(TimeRuns::is_empty) {
                continue;
            }
            let kind = read_kind(observation.catalogue(), id, uv.as_ref());
            let request = request(observation, id, fixed, self.budget, kind)?;
            let mut source = observation.bind_held_summary(&request, selected_times)?;
            let mut buffers = BatchBuffers::with_envelope(source.estimate.peak_buffer_bytes());
            while let Some(event) = source.next(&mut buffers)? {
                if let ReadEvent::Batch(batch) = event {
                    if kind == ReadKind::WidthCheck {
                        let weights = batch.group.weights.expect("weights were requested");
                        if weights.iter().any(|weight| weight.is_finite()) {
                            return Err(PlainSummaryError::Selector {
                                parameter: "avgchannel",
                                reason: "MSv4 UV coverage requires a channel bin covering each used window".into(),
                            });
                        }
                        continue;
                    }
                    acquire(&batch, description, &mut usage, &mut rows)?;
                    if let Some(uv) = &mut uv {
                        visit_uv_batch(&batch, uv.visit);
                    }
                }
            }
        }
        Ok((usage, rows))
    }

    fn verify_generation(&self) -> Result<(), ObservationError> {
        let held = self.directory.metadata().map_err(storage)?;
        let current = std::fs::metadata(&self.path).map_err(storage)?;
        if directory_generation(&held) != self.generation
            || directory_generation(&current) != self.generation
        {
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
    scans: Option<Vec<(i32, i32)>>,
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
        let field = resolve_summary_field(catalogue, options.field.as_deref())?;
        let scans = parse_numeric_id_ranges(options.scan.as_deref().unwrap_or(""), "scan")
            .map_err(|source| error("scan", source.to_string()))?;
        let scans = (!scans.is_empty()).then_some(scans);
        let windows = resolve_summary_windows(options.spw.as_deref())?;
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

    fn resolve_flag_report(
        catalogue: &Catalogue,
        selectors: Msv4FlagSelection<'a>,
    ) -> Result<Self, PlainSummaryError> {
        let field = resolve_summary_field(catalogue, selectors.field)?;
        let scans = selectors
            .scan
            .map(|text| parse_numeric_row_id_ranges(flagdata_lexer_prefix(text), "scan"))
            .transpose()
            .map_err(|error| PlainSummaryError::Selector {
                parameter: "scan",
                reason: error.to_string(),
            })?;
        let windows = selectors.spw
            .map(|text| {
                if text.contains(':') {
                    return Err(PlainSummaryError::Selector {
                        parameter: "spw",
                        reason: "channel qualifiers are unavailable in an MSv4 flag summary; use whole spectral-window IDs".into(),
                    });
                }
                parse_flag_summary_window_ranges(text).map_err(|error| PlainSummaryError::Selector {
                    parameter: "spw",
                    reason: error.to_string(),
                })
            })
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            field,
            scans,
            windows,
            time: None,
        })
    }

    fn filters_integrations(&self) -> bool {
        !matches!(self.field, Field::All) || self.scans.is_some() || self.time.is_some()
    }

    fn times(
        &self,
        observation: &Msv4Observation,
        partition: PartitionId,
    ) -> Result<TimeRuns, ObservationError> {
        let catalogue = observation.catalogue();
        let (fields, scans) = observation
            .calibration_fields_and_scans(partition)
            .ok_or_else(|| unsupported("a base group without field or scan identities"))?;
        if self.scans.is_some()
            && scans
                .iter()
                .any(|id| catalogue.scans[id.0 as usize].number.is_none())
        {
            return Err(unsupported(
                "a nonnumeric MSv4 scan name in a scan selection",
            ));
        }
        let time_selection = if let Some(comparison) = self.time {
            let entry = catalogue.partition(partition);
            // The base reader admits UTC Unix time only. Use the same UTC
            // MJD seconds as the reported integration centres.
            Some((
                comparison,
                EpochView::new(
                    entry.time_scale,
                    entry.time_origin,
                    ArrayView1::from(observation.time_offsets_s(partition)?),
                ),
            ))
        } else {
            None
        };
        let origin = MjdHighPrec::new(0.0, 0.0);
        Ok(TimeRuns::matching(0..fields.len(), |time| {
            let field = fields[time];
            let field_matches = match self.field {
                Field::All => true,
                Field::Id(id) => field == id,
                Field::Name(text) => catalogue.fields[field.0 as usize].name.trim() == text,
            };
            field_matches
                && self.scans.as_ref().is_none_or(|ranges| {
                    let number = catalogue.scans[scans[time].0 as usize]
                        .number
                        .expect("scan numbers checked for this partition");
                    !ranges.is_empty() && matches_number(ranges, number)
                })
                && time_selection.is_none_or(|(comparison, times)| {
                    comparison.holds(times.seconds_since(time, origin))
                })
        }))
    }
}

fn resolve_summary_field<'a>(
    catalogue: &Catalogue,
    value: Option<&'a str>,
) -> Result<Field<'a>, PlainSummaryError> {
    let error = |parameter, reason| PlainSummaryError::Selector { parameter, reason };
    let text = value.unwrap_or("").trim();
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
    Ok(field)
}

fn resolve_summary_windows(value: Option<&str>) -> Result<Vec<(i32, i32)>, PlainSummaryError> {
    let error = |parameter, reason| PlainSummaryError::Selector { parameter, reason };
    let windows = if let Some(text) = value {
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
    Ok(windows)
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

/// Retained catalogue and subtable bytes, plus the transient cost of
/// projecting metadata from the complete catalogue.
fn plan_catalogue(
    observation: &Msv4Observation,
    budget: usize,
) -> Result<(usize, usize), ObservationError> {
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

    let mut largest_grid = 0_usize;
    for (index, entry) in catalogue.partitions.iter().enumerate() {
        let (fields, scans) = observation
            .calibration_fields_and_scans(PartitionId(index as u32))
            .ok_or_else(|| {
                unsupported("the MSv4 summary requires a base group and scan_name in each dataset")
            })?;
        // catalogue_subtables computes spans using one cloned grid at a time.
        let grid_bytes = fields
            .len()
            .saturating_mul(size_of::<FieldId>() + size_of::<f64>())
            .saturating_add(scans.len().saturating_mul(size_of::<ScanId>()))
            .saturating_add(
                entry
                    .baselines
                    .len()
                    .saturating_mul(size_of::<OrderedBaseline>()),
            );
        largest_grid = largest_grid.max(grid_bytes);
    }
    let spans = catalogue
        .fields
        .len()
        .saturating_mul(size_of::<i32>() + size_of::<Option<f64>>())
        .saturating_add(
            catalogue
                .observations
                .len()
                .saturating_mul(size_of::<[f64; 2]>()),
        );
    Ok((resident, largest_grid.saturating_add(spans)))
}

fn reduction_bytes(
    catalogue: &Catalogue,
    partitions: impl Iterator<Item = PartitionId>,
    integrations: usize,
) -> usize {
    let (mut longest_field, mut largest_intents) = (0, 0);
    for id in partitions {
        let partition = catalogue.partition(id);
        for field in &partition.fields {
            longest_field = longest_field.max(catalogue.fields[field.0 as usize].name.len());
        }
        let intents = partition
            .intents
            .iter()
            .map(|intent| size_of::<String>().saturating_add(intent.len()))
            .sum::<usize>();
        largest_intents = largest_intents.max(intents);
    }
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

pub(super) fn grant(required: usize, budget: usize) -> Result<(), ObservationError> {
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

fn grant_sum(fixed: usize, extra: usize, budget: usize) -> Result<usize, ObservationError> {
    let required = fixed
        .checked_add(extra)
        .ok_or(ObservationError::OverBudget {
            what: "the MSv4 observation summary",
            required: usize::MAX,
            budget,
        })?;
    grant(required, budget)?;
    Ok(required)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadKind {
    Summary,
    Uv,
    WidthCheck,
    FlagReport,
    RowCount,
    UnflaggedRows,
    ScanTimes,
}

fn read_kind(catalogue: &Catalogue, id: PartitionId, uv: Option<&UvRead<'_>>) -> ReadKind {
    match uv {
        None => ReadKind::Summary,
        Some(uv) if catalogue.partition(id).frequencies_hz.len() > uv.channel_bin => {
            ReadKind::WidthCheck
        }
        Some(_) => ReadKind::Uv,
    }
}

pub(super) fn request(
    observation: &Msv4Observation,
    id: PartitionId,
    fixed: usize,
    budget: usize,
    kind: ReadKind,
) -> Result<AccessRequest, ObservationError> {
    let partition = observation.catalogue().partition(id);
    let uv = kind == ReadKind::Uv;
    let summary = matches!(kind, ReadKind::Summary | ReadKind::Uv);
    let flag_report = kind == ReadKind::FlagReport;
    let mut request = AccessRequest {
        partitions: vec![id],
        data_group: "base".into(),
        roles: Roles {
            values: false,
            flags: uv || flag_report || kind == ReadKind::UnflaggedRows,
            weights: true,
            uvw: uv,
            time_centroid: false,
            interval: summary,
            exposure: summary && observation.has_exposure(id),
            scan: summary || flag_report || kind == ReadKind::ScanTimes,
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
    let fixed = grant_sum(
        fixed,
        observation.summary_workspace_bytes(&request)?,
        budget,
    )?;
    grant_sum(fixed, one_time, budget)?;
    request.batch_bytes = (budget - fixed).min(TARGET_BATCH_BYTES.max(one_time));
    Ok(request)
}

fn visit_uv_batch(batch: &VisibilityBatch<'_>, visit: &mut dyn FnMut(UvCoverageSample)) {
    let catalogue = batch.catalogue;
    let partition = catalogue.partition(batch.partition);
    let flags = batch.group.flags.expect("flags were requested");
    let weights = batch.group.weights.expect("weights were requested");
    let uvw = batch.group.uvw.expect("UVW was requested");
    let origin = MjdHighPrec::new(0.0, 0.0);
    for (sample, (flags, weights)) in flags.outer_iter().zip(weights.outer_iter()).enumerate() {
        if !has_finite_weight(&weights) {
            continue;
        }
        let [u, v, _] = uvw.metres_at(sample);
        let coord = batch.sample(sample);
        let scan = batch.scan(sample).expect("scans were requested");
        visit(UvCoverageSample {
            field: coord.field.0 as i32,
            scan: catalogue.scans[scan.0 as usize]
                .number
                .expect("numeric scan"),
            observation: partition.observation.0 as i32,
            window: partition.window.0,
            baseline: [
                coord.baseline.antenna1.0 as i32,
                coord.baseline.antenna2.0 as i32,
            ],
            time_s: batch
                .time
                .seconds_since(sample / batch.samples_per_time(), origin),
            uv_m: (u.is_finite() && v.is_finite() && flags.iter().any(|flag| !flag))
                .then_some([u, v]),
        });
    }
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
        let mut interval_seconds = None;
        let mut count = 0_u32;
        let mut exposure_seconds = 0.0;
        for (baseline, weights) in weights.outer_iter().enumerate() {
            if !has_finite_weight(&weights) {
                continue;
            }
            let interval = match interval_seconds {
                Some(value) => value,
                None => {
                    let value = batch
                        .interval_s(sample)
                        .filter(|value| value.is_finite())
                        .ok_or_else(invalid_time)?;
                    interval_seconds = Some(value);
                    value
                }
            };
            count += 1;
            let exposure = batch.exposure_s(sample + baseline).unwrap_or(interval);
            if !exposure.is_finite() {
                return Err(invalid_time());
            }
            exposure_seconds += exposure;
            let endpoints = batch.baselines[baseline];
            usage.used_antenna_ids.insert(endpoints.antenna1.0 as usize);
            usage.used_antenna_ids.insert(endpoints.antenna2.0 as usize);
        }
        let Some(interval_seconds) = interval_seconds else {
            continue;
        };
        if !exposure_seconds.is_finite() {
            return Err(invalid_time());
        }
        let time = batch.time.seconds_since(index, origin);
        if !time.is_finite() {
            return Err(unsupported("a nonfinite timestamp of an MSv4 acquisition"));
        }
        if !(time - interval_seconds / 2.0).is_finite()
            || !(time + interval_seconds / 2.0).is_finite()
        {
            return Err(invalid_time());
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation_io::{Msv4Codec, Msv4ProcessingSetWriter, Msv4StorageOptions};
    use casa_observation::WindowId;
    use flate2::read::GzDecoder;

    fn uneven_windows(root: &Path) -> PathBuf {
        let archive = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(GzDecoder::new(archive.as_slice()))
            .unpack(root)
            .expect("trial archive");
        let trial = Msv4Observation::open(root.join("ms_trial.ps.zarr")).expect("trial");
        let first = PartitionId(0);
        let small = trial.grid(first, "base").expect("trial grid");
        let mut catalogue = trial.catalogue().as_ref().clone();
        let mut window = catalogue.windows[0].clone();
        window.name = "small_window".into();
        let mut entry = catalogue.partitions[0].clone();
        entry.window = WindowId(1);
        entry.spectral_window = window.name.clone();
        catalogue.windows.push(window);
        catalogue.partitions.push(entry);
        let mut large = small.clone();
        let repeats = 512;
        large.times_s = (0..small.times_s.len() * repeats)
            .map(|time| small.times_s[0] + time as f64 * small.interval_s)
            .collect();
        large.field_per_time = small.field_per_time.repeat(repeats);
        large.scan_per_time = small.scan_per_time.repeat(repeats);
        let centroids = [&large, &small].map(|grid| {
            grid.times_s
                .iter()
                .flat_map(|&offset| std::iter::repeat_n(offset, grid.baselines.len()))
                .collect::<Vec<_>>()
        });

        let path = root.join("uneven.ps.zarr");
        let set = Msv4ProcessingSetWriter::create(&path).expect("create set");
        let request = AccessRequest {
            partitions: vec![first],
            data_group: "base".into(),
            roles: Roles::ALL,
            weights: WeightRequest::Stored,
            channels: 0..8,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let mut traversal = trial.bind_read(&request).expect("trial traversal");
        let mut buffers = BatchBuffers::default();
        let Some(ReadEvent::Batch(batch)) = traversal.next(&mut buffers).expect("trial batch")
        else {
            panic!("expected the trial payload");
        };
        assert_eq!(batch.times(), 12);
        for ((partition, name, grid), centroids) in
            [(first, "large", &large), (PartitionId(1), "small", &small)]
                .into_iter()
                .zip(&centroids)
        {
            let storage = Msv4StorageOptions {
                dataset_name: name.into(),
                creator: "casa-rs summary test".into(),
                creation_date: "2026-10-24T00:00:00+00:00".into(),
                chunks: [120, 10, 8, 4],
                codec: Msv4Codec::BloscLz4,
            };
            let mut writer = set
                .dataset(&catalogue, partition, &["base"], grid, &storage)
                .expect("declare window");
            for (offsets, centroids) in grid
                .times_s
                .chunks_exact(batch.times())
                .zip(centroids.chunks_exact(batch.samples()))
            {
                let mut shifted = batch;
                shifted.partition = partition;
                shifted.time =
                    EpochView::new(grid.time_scale, grid.time_origin, ArrayView1::from(offsets));
                shifted.timing.centroid = Some(EpochView::new(
                    grid.time_scale,
                    grid.time_origin,
                    ArrayView1::from(centroids),
                ));
                writer
                    .write_batch(&shifted)
                    .expect("write trial acquisitions");
            }
            writer.finish().expect("finish window");
        }
        set.finish().expect("publish set")
    }

    #[test]
    fn spw_summary_budget_counts_only_matched_window_integrations() {
        let root = tempfile::tempdir().expect("scratch");
        let path = uneven_windows(root.path());
        let mut source = Msv4SummarySource::bind(&path).expect("bind set");
        let mut opening_peak = 0;
        drop(
            Msv4Observation::open_summary_base(&path, &source.directory, &mut |bytes| {
                opening_peak = opening_peak.max(bytes);
                Ok(())
            })
            .expect("open the full base catalogue"),
        );
        let budget = opening_peak + (1 << 20);
        source.budget = budget;
        let all = ListObsOptions::default();
        assert!(matches!(source.summarize(&all, false),
            Err(PlainSummaryError::Observation(ObservationError::OverBudget { required, budget: cap, .. }))
                if cap == budget && required > cap
        ));

        let selected = ListObsOptions {
            spw: Some("1".into()),
            field: Some("0".into()),
            ..all.clone()
        };
        let (report, _) = source
            .summarize(&selected, false)
            .expect("the small window fits with an integration mask");
        assert_eq!(report.measurement_set.row_count, 120);
        assert_eq!(report.spectral_windows[0].spectral_window_id, 1);
        assert_eq!(report.spectral_windows[0].name, "small_window");
        let missing = ListObsOptions {
            spw: Some("2".into()),
            ..all.clone()
        };
        let (empty, _) = source
            .summarize(&missing, false)
            .expect("an absent window needs no scan rows");
        assert_eq!(empty.measurement_set.row_count, 0);
        assert!(empty.spectral_windows.is_empty());

        source.budget = usize::MAX;
        let (full, _) = source
            .summarize(&all, false)
            .expect("the entire store is readable with a larger grant");
        assert_eq!(full.measurement_set.row_count, 12 * 513 * 10);
        assert_eq!(full.spectral_windows.len(), 2);
    }

    #[test]
    fn acquire_skips_unacquired_nan_interval_and_rejects_overflow_and_grant_sum() {
        assert!(matches!(
            grant_sum(usize::MAX, 1, usize::MAX),
            Err(ObservationError::OverBudget { .. })
        ));
        let root = tempfile::tempdir().expect("scratch");
        let archive = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(GzDecoder::new(archive.as_slice()))
            .unpack(root.path())
            .expect("trial archive");
        let trial = Msv4Observation::open(root.path().join("ms_trial.ps.zarr")).expect("trial");
        let req = request(&trial, PartitionId(0), 0, usize::MAX, ReadKind::Summary).expect("req");
        let mut trav = trial.bind_read(&req).expect("trav");
        let mut bufs = BatchBuffers::default();
        let Some(ReadEvent::Batch(batch)) = trav.next(&mut bufs).expect("batch") else {
            panic!("expected batch");
        };
        // All-padding batch with NaN interval must be skipped cleanly.
        let mut pad = batch;
        let nan_weights = ndarray::Array3::from_elem(batch.shape(), f32::NAN);
        pad.group.weights = Some(nan_weights.view());
        pad.timing.interval_s = Some(casa_observation::Shared::Constant(f64::NAN));
        let (mut usage, mut rows) = (MainUsage::default(), ScanRows::with_capacity(1));
        acquire(&pad, 0, &mut usage, &mut rows).expect("all-padding NaN interval skipped");
        assert!(rows.rows.is_empty());
        // Acquired batch with overflowing exposure sum must fail.
        let mut overflow = batch;
        overflow.timing.exposure_s = Some(casa_observation::Shared::Constant(f64::MAX));
        assert!(matches!(
            acquire(&overflow, 0, &mut usage, &mut rows),
            Err(ObservationError::Unsupported { .. })
        ));
    }
}
