// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's flagdata summary (#931): the flagged and total samples of a
//! selection, overall and per antenna, array, correlation, field,
//! observation, scan and spectral window.
//!
//! The counts follow CASA 6.7.6.14's summary agent, as its own runs show:
//! - a sample is one correlation of one channel of one row;
//! - a channel selection (`spw='0:0~3'`) counts only the channels it
//!   selects, in every breakdown and in the totals;
//! - a cross-correlation counts for both of its antennas, an
//!   autocorrelation once for its one;
//! - antennas, fields and correlations are keyed by name, the others by id.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use casa_core::ArrayValue;
use casa_core::cancellation::Cancellation;
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut};
use ndarray::ArrayD;
use rayon::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{
    ChannelSelection, CorrelationSelection, FLAG_COLUMN, FlagDataMode, FlagDataReport,
    FlaggingError, check_cancelled, data_description_spw_map, display_ms_path, load_i32_cells,
};
use casa_ms::MeasurementSet;
use casa_ms::stokes_name;

/// Rows read at once; the summary holds a block's ids, never all of them.
const BLOCK_ROWS: usize = 65_536;

/// The flagged and total samples of one summary entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FlagCounts {
    /// Flagged samples.
    pub flagged: u64,
    /// All samples.
    pub total: u64,
}

impl FlagCounts {
    pub(crate) fn add(&mut self, other: Self) {
        self.flagged += other.flagged;
        self.total += other.total;
    }
}

/// Breakdowns and filters requested by CASA's flagdata summary task.
#[derive(Debug, Clone, Copy)]
pub struct FlagSummaryOptions {
    /// Report counts for each selected channel in its spectral window.
    pub spwchan: bool,
    /// Report counts for each correlation in its spectral window.
    pub spwcorr: bool,
    /// Report baseline and antenna/scan counts.
    pub basecnt: bool,
    /// Report a separate breakdown for each field.
    pub fieldcnt: bool,
    /// Minimum flagged fraction of a reported entry.
    pub minrel: f64,
    /// Maximum flagged fraction of a reported entry.
    pub maxrel: f64,
    /// Minimum flagged samples of a reported entry.
    pub minabs: i64,
    /// Maximum flagged samples of a reported entry. Negative values are unbounded.
    pub maxabs: i64,
}

impl Default for FlagSummaryOptions {
    fn default() -> Self {
        Self {
            spwchan: false,
            spwcorr: false,
            basecnt: false,
            fieldcnt: false,
            minrel: 0.0,
            maxrel: 1.0,
            minabs: 0,
            maxabs: -1,
        }
    }
}

impl FlagSummaryOptions {
    pub(crate) fn includes(self, counts: FlagCounts) -> bool {
        let fraction = counts.flagged as f64 / counts.total as f64;
        !((self.minabs > 0 && counts.flagged < self.minabs as u64)
            || (self.maxabs >= 0 && counts.flagged > self.maxabs as u64)
            || fraction < self.minrel
            || fraction > self.maxrel)
    }

    fn has_bounds(self) -> bool {
        self.minrel != 0.0 || self.maxrel != 1.0 || self.minabs > 0 || self.maxabs >= 0
    }
}

/// CASA's flagdata summary of a selection: the counts overall and broken
/// down by each axis CASA's summary agent reports.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FlagSummaryBreakdown {
    /// Per antenna name.
    pub antenna: BTreeMap<String, FlagCounts>,
    /// Per antenna and scan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub antenna_scan: Option<BTreeMap<String, FlagCounts>>,
    /// Per ARRAY_ID.
    pub array: BTreeMap<String, FlagCounts>,
    /// Per baseline in the stored antenna order.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<BTreeMap<String, FlagCounts>>,
    /// Per correlation, by its Stokes name (`XX`, `RR`, `I`...).
    pub correlation: BTreeMap<String, FlagCounts>,
    /// Per field name.
    pub field: BTreeMap<String, FlagCounts>,
    /// Per OBSERVATION_ID.
    pub observation: BTreeMap<String, FlagCounts>,
    /// Per SCAN_NUMBER.
    pub scan: BTreeMap<String, FlagCounts>,
    /// Per spectral window id.
    pub spw: BTreeMap<String, FlagCounts>,
    /// Per spectral window and selected channel index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spw_channel: Option<BTreeMap<String, FlagCounts>>,
    /// Per spectral window and correlation name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spw_correlation: Option<BTreeMap<String, FlagCounts>>,
    /// The whole selection.
    pub overall: FlagCounts,
    /// Separate summaries keyed by field name when fieldcnt is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_field: Option<BTreeMap<String, FlagSummaryBreakdown>>,
}

impl FlagSummaryBreakdown {
    pub(crate) fn with_options(options: FlagSummaryOptions) -> Self {
        Self {
            antenna_scan: options.basecnt.then(BTreeMap::new),
            baseline: options.basecnt.then(BTreeMap::new),
            spw_channel: options.spwchan.then(BTreeMap::new),
            spw_correlation: options.spwcorr.then(BTreeMap::new),
            ..Self::default()
        }
    }

    pub(crate) fn set_channel_counts(&mut self, src: BTreeMap<i32, Vec<FlagCounts>>) {
        if let Some(dst) = &mut self.spw_channel {
            for (spw, chans) in src {
                for (index, counts) in chans.into_iter().enumerate() {
                    dst.insert(format!("{spw}:{index}"), counts);
                }
            }
        }
    }

    pub(crate) fn filter_entries(&mut self, options: FlagSummaryOptions) {
        if !options.has_bounds() {
            return;
        }
        let axes = [
            &mut self.antenna,
            &mut self.array,
            &mut self.correlation,
            &mut self.field,
            &mut self.observation,
            &mut self.scan,
            &mut self.spw,
        ];
        for axis in axes
            .into_iter()
            .chain(&mut self.antenna_scan)
            .chain(&mut self.baseline)
            .chain(&mut self.spw_channel)
            .chain(&mut self.spw_correlation)
        {
            axis.retain(|_, counts| options.includes(*counts));
        }
    }
}

/// The names and windows a row's ids resolve to.
struct Lookup<'a> {
    antenna: Vec<String>,
    field: Vec<String>,
    ddid_to_spw: BTreeMap<i32, i32>,
    ddid_correlations: BTreeMap<i32, Vec<String>>,
    correlation_selection: Option<&'a CorrelationSelection>,
    calibration: bool,
}

impl<'a> Lookup<'a> {
    fn read(
        ms: &MeasurementSet,
        correlation_selection: Option<&'a CorrelationSelection>,
    ) -> Result<Self, FlaggingError> {
        let failed = |what: &str, source: casa_ms::MsError| FlaggingError::MutateFlags {
            path: display_ms_path(ms),
            reason: format!("read {what}: {source}"),
        };
        let antennas = ms.antenna().map_err(|error| failed("ANTENNA", error))?;
        let antenna = (0..antennas.row_count())
            .map(|row| antennas.name(row))
            .collect::<Result<_, _>>()
            .map_err(|error| failed("ANTENNA names", error))?;
        let fields = ms.field().map_err(|error| failed("FIELD", error))?;
        let field = (0..fields.row_count())
            .map(|row| fields.name(row))
            .collect::<Result<_, _>>()
            .map_err(|error| failed("FIELD names", error))?;
        let calibration = ms.main_table().info().table_type == "Calibration";
        if calibration {
            return Ok(Self {
                antenna,
                field,
                ddid_to_spw: BTreeMap::new(),
                ddid_correlations: BTreeMap::new(),
                correlation_selection,
                calibration,
            });
        }
        let polarization = ms
            .polarization()
            .map_err(|error| failed("POLARIZATION", error))?;
        let descriptions = ms
            .data_description()
            .map_err(|error| failed("DATA_DESCRIPTION", error))?;
        let mut ddid_correlations = BTreeMap::new();
        for row in 0..descriptions.row_count() {
            let polarization_id = descriptions
                .polarization_id(row)
                .map_err(|error| failed("DATA_DESCRIPTION", error))?;
            let names = polarization
                .corr_type(polarization_id as usize)
                .map_err(|error| failed("POLARIZATION CORR_TYPE", error))?
                .into_iter()
                .map(|code| stokes_name(code).to_string())
                .collect();
            ddid_correlations.insert(row as i32, names);
        }
        Ok(Self {
            antenna,
            field,
            ddid_to_spw: data_description_spw_map(ms)?,
            ddid_correlations,
            correlation_selection,
            calibration,
        })
    }

    fn field_name(&self, ms: &MeasurementSet, row: usize, id: i32) -> Result<&str, FlaggingError> {
        if self.calibration && id == -1 {
            return Ok("-1");
        }
        self.field
            .get(usize::try_from(id).unwrap_or(usize::MAX))
            .map(String::as_str)
            .ok_or_else(|| invalid(ms, format!("row {row}: no field {id}")))
    }
}

/// The ids of a block of rows.
struct BlockIds {
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    array: Vec<i32>,
    field: Vec<i32>,
    observation: Vec<i32>,
    scan: Vec<i32>,
    ddid: Vec<i32>,
}

impl BlockIds {
    fn read(ms: &MeasurementSet, rows: &[usize], calibration: bool) -> Result<Self, FlaggingError> {
        let table = ms.main_table();
        let path = display_ms_path(ms);
        let has_obs = !calibration
            || table
                .schema()
                .is_none_or(|schema| schema.contains_column("OBSERVATION_ID"));
        let mut antenna1 = Vec::new();
        let mut antenna2 = Vec::new();
        let mut array = Vec::new();
        let mut field = Vec::new();
        let mut observation = Vec::new();
        let mut scan = Vec::new();
        let mut ddid = Vec::new();
        let filled = {
            let mut dests = vec![
                RequiredScalarColumnDestination::new(
                    "ANTENNA1",
                    RequiredScalarColumnValuesMut::Int32(&mut antenna1),
                ),
                RequiredScalarColumnDestination::new(
                    "ANTENNA2",
                    RequiredScalarColumnValuesMut::Int32(&mut antenna2),
                ),
                RequiredScalarColumnDestination::new(
                    "FIELD_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut field),
                ),
                RequiredScalarColumnDestination::new(
                    "SCAN_NUMBER",
                    RequiredScalarColumnValuesMut::Int32(&mut scan),
                ),
                RequiredScalarColumnDestination::new(
                    if calibration {
                        "SPECTRAL_WINDOW_ID"
                    } else {
                        "DATA_DESC_ID"
                    },
                    RequiredScalarColumnValuesMut::Int32(&mut ddid),
                ),
            ];
            if !calibration {
                dests.push(RequiredScalarColumnDestination::new(
                    "ARRAY_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut array),
                ));
            }
            if has_obs {
                dests.push(RequiredScalarColumnDestination::new(
                    "OBSERVATION_ID",
                    RequiredScalarColumnValuesMut::Int32(&mut observation),
                ));
            }
            table.required_scalar_columns_for_rows_into(rows, &mut dests)
        };
        if filled.is_ok() {
            if calibration {
                array.resize(rows.len(), -1);
            }
            if !has_obs {
                observation.resize(rows.len(), 0);
            }
            return Ok(Self {
                antenna1,
                antenna2,
                array,
                field,
                observation,
                scan,
                ddid,
            });
        }
        let column = |name: &str| load_i32_cells(table, rows, name, &path);
        Ok(Self {
            antenna1: column("ANTENNA1")?,
            antenna2: column("ANTENNA2")?,
            array: if calibration {
                vec![-1; rows.len()]
            } else {
                column("ARRAY_ID")?
            },
            field: column("FIELD_ID")?,
            // CASA's pre-v4.1 calibration table reader supplies observation 0.
            observation: if !has_obs {
                vec![0; rows.len()]
            } else {
                column("OBSERVATION_ID")?
            },
            scan: column("SCAN_NUMBER")?,
            ddid: column(if calibration {
                "SPECTRAL_WINDOW_ID"
            } else {
                "DATA_DESC_ID"
            })?,
        })
    }
}

/// The summary-mode report of `rows`: it changes nothing, and carries the
/// summary with its overall counts.
pub(super) fn report(
    ms: &MeasurementSet,
    rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    options: FlagSummaryOptions,
    cancellation: Option<&Cancellation>,
) -> Result<FlagDataReport, FlaggingError> {
    if correlations.is_some_and(|selection| !selection.has_setup()) {
        // With no matching polarization setup CASA cannot create the agent.
        return Err(FlaggingError::MissingCorrelationSummary);
    }
    let summary = summarize(
        ms,
        rows,
        channel_selections,
        correlations,
        options,
        cancellation,
    )?;
    let report = summary_report(summary, rows.len());
    tracing::info!(
        path = %display_ms_path(ms),
        selected_rows = report.selected_rows,
        flagged_samples = report.flagged_samples,
        total_samples = report.total_samples,
        "flagdata summary completed"
    );
    Ok(report)
}

fn summary_report(summary: FlagSummaryBreakdown, selected_rows: usize) -> FlagDataReport {
    FlagDataReport {
        mode: FlagDataMode::Summary,
        selected_rows,
        changed_rows: 0,
        changed_samples: 0,
        flagged_samples: summary.overall.flagged as usize,
        total_samples: summary.overall.total as usize,
        backup_version: None,
        timedev: None,
        freqdev: None,
        rflag_report: None,
        summary: Some(summary),
    }
}

/// CASA's summary of the flags of `rows`, counting the channels
/// `channel_selections` selects in each window, or all of them.
fn summarize(
    ms: &MeasurementSet,
    rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    options: FlagSummaryOptions,
    cancellation: Option<&Cancellation>,
) -> Result<FlagSummaryBreakdown, FlaggingError> {
    let lookup = Lookup::read(ms, correlations)?;
    let mut global_acc = (!options.fieldcnt).then(|| SummaryAcc::new(&lookup, options));
    let mut by_field_acc: Option<BTreeMap<i32, SummaryAcc>> = options.fieldcnt.then(BTreeMap::new);
    let flags = ms
        .main_table()
        .column_accessor(FLAG_COLUMN)
        .map_err(|source| invalid(ms, source.to_string()))?;
    const READ_BATCH_ROWS: usize = 4096;
    for block in rows.chunks(BLOCK_ROWS) {
        let ids = BlockIds::read(ms, block, lookup.calibration)?;
        for (batch_index, batch) in block.chunks(READ_BATCH_ROWS).enumerate() {
            check_cancelled(cancellation)?;
            let start = batch_index * READ_BATCH_ROWS;
            let (slots, selected): (Vec<_>, Vec<_>) = batch
                .iter()
                .copied()
                .enumerate()
                .map(|(offset, row)| (start + offset, row))
                .filter(|&(slot, _)| {
                    correlations
                        .is_none_or(|selection| !selection.planes(ids.ddid[slot]).is_empty())
                })
                .unzip();
            if selected.is_empty() {
                continue;
            }
            let chunk_size = 512usize;
            let results: Vec<Result<SummaryChunkResult, FlaggingError>> =
                if let Some(ArrayValue::Bool(packed)) = flags
                    .packed_2d_cells_uncached(&selected)
                    .map_err(|source| invalid(ms, source.to_string()))?
                    && packed.ndim() == 3
                    && packed.shape()[2] == selected.len()
                    && let Some(flat) = packed.as_slice_memory_order()
                    && {
                        let nc = packed.shape()[0];
                        let nk = packed.shape()[1];
                        packed.strides() == [1isize, nc as isize, (nc * nk) as isize]
                    }
                {
                    let n_corr = packed.shape()[0];
                    let n_chan = packed.shape()[1];
                    let row_len = n_corr * n_chan;
                    let slot_chunks: Vec<_> = slots.chunks(chunk_size).collect();
                    let row_chunks: Vec<_> = selected.chunks(chunk_size).collect();
                    let data_chunks: Vec<_> = flat.chunks(chunk_size * row_len).collect();
                    (0..data_chunks.len())
                        .into_par_iter()
                        .map(|ci| {
                            summarize_packed_chunk(
                                ms,
                                &lookup,
                                &ids,
                                slot_chunks[ci],
                                row_chunks[ci],
                                data_chunks[ci],
                                n_corr,
                                n_chan,
                                channel_selections,
                                options,
                            )
                        })
                        .collect()
                } else {
                    let cells = flags
                        .array_cells_owned_uncached(&selected)
                        .map_err(|source| invalid(ms, source.to_string()))?;
                    let slot_chunks: Vec<_> = slots.chunks(chunk_size).collect();
                    let row_chunks: Vec<_> = selected.chunks(chunk_size).collect();
                    let cell_chunks: Vec<_> = cells.chunks(chunk_size).collect();
                    (0..cell_chunks.len())
                        .into_par_iter()
                        .map(|ci| {
                            summarize_chunk(
                                ms,
                                &lookup,
                                &ids,
                                slot_chunks[ci],
                                row_chunks[ci],
                                cell_chunks[ci],
                                channel_selections,
                                options,
                            )
                        })
                        .collect()
                };
            for res in results {
                match res? {
                    SummaryChunkResult::Combined(part) => {
                        if let Some(acc) = &mut global_acc {
                            acc.merge(*part);
                        }
                    }
                    SummaryChunkResult::ByField(parts) => {
                        let map = by_field_acc.as_mut().expect("fieldcnt enabled");
                        for (fid, part) in parts {
                            map.entry(fid)
                                .or_insert_with(|| SummaryAcc::new(&lookup, options))
                                .merge(part);
                        }
                    }
                }
            }
        }
    }
    check_cancelled(cancellation)?;
    if let Some(by_field_acc) = by_field_acc {
        let mut fields = BTreeMap::<String, FlagSummaryBreakdown>::new();
        for (fid, acc) in by_field_acc {
            let name = lookup.field_name(ms, 0, fid)?;
            let part = acc.into_breakdown(&lookup, options);
            match fields.get_mut(name) {
                Some(existing) => merge_breakdowns(existing, part),
                None => {
                    fields.insert(name.to_string(), part);
                }
            }
        }
        if let Some(reserved) = ["type", "name"]
            .into_iter()
            .find(|name| fields.contains_key(*name))
        {
            return Err(invalid(
                ms,
                format!(
                    "RecordRep::defineDataField - incorrect data type used for field {reserved}"
                ),
            ));
        }
        let mut summary = FlagSummaryBreakdown::with_options(options);
        let mut by_field = BTreeMap::new();
        for (name, field) in fields {
            summary.overall.add(field.overall);
            if options.includes(field.overall) {
                by_field.insert(name, field);
            }
        }
        summary.by_field = Some(by_field);
        Ok(summary)
    } else {
        let mut summary = global_acc
            .expect("global summary")
            .into_breakdown(&lookup, options);
        summary.filter_entries(options);
        Ok(summary)
    }
}

enum SummaryChunkResult {
    Combined(Box<SummaryAcc>),
    ByField(BTreeMap<i32, SummaryAcc>),
}

#[allow(clippy::too_many_arguments)]
fn summarize_packed_chunk(
    ms: &MeasurementSet,
    lookup: &Lookup<'_>,
    ids: &BlockIds,
    slots: &[usize],
    rows: &[usize],
    flat: &[bool],
    n_corr: usize,
    n_chan: usize,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    options: FlagSummaryOptions,
) -> Result<SummaryChunkResult, FlaggingError> {
    let mut single = (!options.fieldcnt).then(|| SummaryAcc::new(lookup, options));
    let mut by_field = options.fieldcnt.then(BTreeMap::<i32, SummaryAcc>::new);
    let mut chan_cache = HashMap::<(i32, usize), (Vec<usize>, bool)>::new();
    let row_len = n_corr * n_chan;
    let mut plane_flagged = vec![0u64; n_corr];

    for ((&slot, &row), row_slice) in slots.iter().zip(rows).zip(flat.chunks_exact(row_len)) {
        let fid = ids.field[slot];
        lookup.field_name(ms, row, fid)?;
        let target = match &mut by_field {
            Some(map) => map
                .entry(fid)
                .or_insert_with(|| SummaryAcc::new(lookup, options)),
            None => single.as_mut().expect("single accumulator"),
        };
        let ddid = ids.ddid[slot];
        let spw = if lookup.calibration {
            ddid
        } else {
            lookup.ddid_to_spw.get(&ddid).copied().ok_or_else(|| {
                invalid(
                    ms,
                    format!("row {row}: DATA_DESC_ID {ddid} has no spectral window"),
                )
            })?
        };
        let (selected, contiguous) =
            resolve_chan_cache(ms, spw, n_chan, channel_selections, &mut chan_cache)?;
        let planes = lookup
            .correlation_selection
            .map(|selection| selection.planes(ddid));
        let all_planes = planes.is_none()
            || planes
                .is_some_and(|p| p.len() == n_corr && p.iter().enumerate().all(|(i, &v)| i == v));
        let ddid_key = if lookup.calibration { -1 } else { ddid };

        let mut row_counts = FlagCounts::default();
        if contiguous && all_planes {
            plane_flagged.fill(0);
            if let Some(spw_channel) = &mut target.spw_channel {
                let vec = spw_channel.entry(spw).or_default();
                if vec.len() < n_chan {
                    vec.resize(n_chan, FlagCounts::default());
                }
                let total = n_corr as u64;
                for (ch, ch_slice) in row_slice.chunks_exact(n_corr).enumerate() {
                    let mut ch_fl = 0u64;
                    for (plane, &b) in ch_slice.iter().enumerate() {
                        let bit = u64::from(b);
                        plane_flagged[plane] += bit;
                        ch_fl += bit;
                    }
                    vec[ch].flagged += ch_fl;
                    vec[ch].total += total;
                }
            } else {
                for ch_slice in row_slice.chunks_exact(n_corr) {
                    for (plane, &b) in ch_slice.iter().enumerate() {
                        plane_flagged[plane] += u64::from(b);
                    }
                }
            }
            for (plane, &flagged) in plane_flagged.iter().enumerate() {
                let counts = FlagCounts {
                    flagged,
                    total: n_chan as u64,
                };
                if let Some(spw_corr) = &mut target.spw_correlation {
                    spw_corr
                        .entry((spw, ddid_key, plane))
                        .or_default()
                        .add(counts);
                }
                target.add_correlation(ddid_key, plane, counts);
                row_counts.add(counts);
            }
        } else {
            let active_planes: Vec<usize> = (0..n_corr)
                .filter(|plane| planes.is_none_or(|p| p.binary_search(plane).is_ok()))
                .collect();
            for &plane in &active_planes {
                let flagged = selected
                    .iter()
                    .filter(|&&ch| row_slice[ch * n_corr + plane])
                    .count() as u64;
                let counts = FlagCounts {
                    flagged,
                    total: selected.len() as u64,
                };
                if let Some(spw_corr) = &mut target.spw_correlation {
                    spw_corr
                        .entry((spw, ddid_key, plane))
                        .or_default()
                        .add(counts);
                }
                target.add_correlation(ddid_key, plane, counts);
                row_counts.add(counts);
            }
            if let Some(spw_channel) = &mut target.spw_channel {
                let vec = spw_channel.entry(spw).or_default();
                if vec.len() < selected.len() {
                    vec.resize(selected.len(), FlagCounts::default());
                }
                let total = active_planes.len() as u64;
                for (dst, &ch) in vec[..selected.len()].iter_mut().zip(selected.iter()) {
                    let flagged = active_planes
                        .iter()
                        .filter(|&&p| row_slice[ch * n_corr + p])
                        .count() as u64;
                    dst.flagged += flagged;
                    dst.total += total;
                }
            }
        }
        record_row_ids(ms, lookup, ids, (slot, row), spw, row_counts, target)?;
    }

    Ok(match by_field {
        Some(map) => SummaryChunkResult::ByField(map),
        None => SummaryChunkResult::Combined(Box::new(single.expect("single accumulator"))),
    })
}

fn resolve_chan_cache<'a>(
    ms: &MeasurementSet,
    spw: i32,
    channels: usize,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    chan_cache: &'a mut HashMap<(i32, usize), (Vec<usize>, bool)>,
) -> Result<(&'a [usize], bool), FlaggingError> {
    if let std::collections::hash_map::Entry::Vacant(entry) = chan_cache.entry((spw, channels)) {
        let (indices, contiguous) = match channel_selections.and_then(|s| s.get(&spw)) {
            Some(selection) => {
                let idx = selection.indices(channels).map_err(|source| {
                    invalid(ms, format!("resolve SPW {spw} channels: {source}"))
                })?;
                let contig = idx.len() == channels && idx.iter().enumerate().all(|(i, &c)| i == c);
                (idx, contig)
            }
            None => ((0..channels).collect(), true),
        };
        entry.insert((indices, contiguous));
    }
    let (selected, contiguous) = &chan_cache[&(spw, channels)];
    Ok((selected.as_slice(), *contiguous))
}

#[allow(clippy::too_many_arguments)]
fn summarize_chunk(
    ms: &MeasurementSet,
    lookup: &Lookup<'_>,
    ids: &BlockIds,
    slots: &[usize],
    rows: &[usize],
    cells: &[Option<ArrayValue>],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    options: FlagSummaryOptions,
) -> Result<SummaryChunkResult, FlaggingError> {
    let mut single = (!options.fieldcnt).then(|| SummaryAcc::new(lookup, options));
    let mut by_field = options.fieldcnt.then(BTreeMap::<i32, SummaryAcc>::new);
    let mut chan_cache = HashMap::<(i32, usize), (Vec<usize>, bool)>::new();

    for ((&slot, &row), cell) in slots.iter().zip(rows).zip(cells) {
        let Some(ArrayValue::Bool(flags)) = cell else {
            return Err(invalid(
                ms,
                format!("FLAG row {row} must be a Boolean array"),
            ));
        };
        let fid = ids.field[slot];
        lookup.field_name(ms, row, fid)?;
        let target = match &mut by_field {
            Some(map) => map
                .entry(fid)
                .or_insert_with(|| SummaryAcc::new(lookup, options)),
            None => single.as_mut().expect("single accumulator"),
        };
        add_row_acc(
            ms,
            lookup,
            ids,
            (slot, row),
            flags,
            channel_selections,
            &mut chan_cache,
            target,
        )?;
    }

    Ok(match by_field {
        Some(map) => SummaryChunkResult::ByField(map),
        None => SummaryChunkResult::Combined(Box::new(single.expect("single accumulator"))),
    })
}

#[derive(Default)]
struct FlatIdCounts {
    dense: Vec<FlagCounts>,
    extra: BTreeMap<i32, FlagCounts>,
}

impl FlatIdCounts {
    fn add(&mut self, id: i32, counts: FlagCounts) {
        if id >= 0 && (id as usize) < 4096 {
            let idx = id as usize;
            if self.dense.len() <= idx {
                self.dense.resize(idx + 1, FlagCounts::default());
            }
            self.dense[idx].add(counts);
        } else {
            self.extra.entry(id).or_default().add(counts);
        }
    }

    fn merge(&mut self, other: Self) {
        if self.dense.len() < other.dense.len() {
            self.dense.resize(other.dense.len(), FlagCounts::default());
        }
        for (dst, src) in self.dense.iter_mut().zip(other.dense) {
            dst.add(src);
        }
        for (k, v) in other.extra {
            self.extra.entry(k).or_default().add(v);
        }
    }

    fn write_into(self, out: &mut BTreeMap<String, FlagCounts>) {
        for (idx, counts) in self.dense.into_iter().enumerate() {
            if counts.total > 0 {
                out.insert(idx.to_string(), counts);
            }
        }
        for (k, v) in self.extra {
            out.insert(k.to_string(), v);
        }
    }
}

struct SummaryAcc {
    antenna: Vec<FlagCounts>,
    antenna_scan: Option<HashMap<(usize, i32), FlagCounts>>,
    array: FlatIdCounts,
    baseline: Option<HashMap<(usize, usize), FlagCounts>>,
    correlation: HashMap<(i32, usize), FlagCounts>,
    field: Vec<FlagCounts>,
    calib_neg1_field: FlagCounts,
    observation: FlatIdCounts,
    scan: FlatIdCounts,
    spw: FlatIdCounts,
    spw_channel: Option<BTreeMap<i32, Vec<FlagCounts>>>,
    spw_correlation: Option<HashMap<(i32, i32, usize), FlagCounts>>,
    overall: FlagCounts,
}

impl SummaryAcc {
    fn new(lookup: &Lookup<'_>, options: FlagSummaryOptions) -> Self {
        Self {
            antenna: vec![FlagCounts::default(); lookup.antenna.len()],
            antenna_scan: options.basecnt.then(HashMap::new),
            array: FlatIdCounts::default(),
            baseline: options.basecnt.then(HashMap::new),
            correlation: HashMap::new(),
            field: vec![FlagCounts::default(); lookup.field.len()],
            calib_neg1_field: FlagCounts::default(),
            observation: FlatIdCounts::default(),
            scan: FlatIdCounts::default(),
            spw: FlatIdCounts::default(),
            spw_channel: options.spwchan.then(BTreeMap::new),
            spw_correlation: options.spwcorr.then(HashMap::new),
            overall: FlagCounts::default(),
        }
    }

    #[inline]
    fn add_correlation(&mut self, ddid_key: i32, plane: usize, counts: FlagCounts) {
        self.correlation
            .entry((ddid_key, plane))
            .or_default()
            .add(counts);
    }

    fn merge(&mut self, other: Self) {
        for (dst, src) in self.antenna.iter_mut().zip(other.antenna) {
            dst.add(src);
        }
        if let (Some(dst), Some(src)) = (&mut self.antenna_scan, other.antenna_scan) {
            for (k, v) in src {
                dst.entry(k).or_default().add(v);
            }
        }
        self.array.merge(other.array);
        if let (Some(dst), Some(src)) = (&mut self.baseline, other.baseline) {
            for (k, v) in src {
                dst.entry(k).or_default().add(v);
            }
        }
        for (k, v) in other.correlation {
            self.correlation.entry(k).or_default().add(v);
        }
        for (dst, src) in self.field.iter_mut().zip(other.field) {
            dst.add(src);
        }
        self.calib_neg1_field.add(other.calib_neg1_field);
        self.observation.merge(other.observation);
        self.scan.merge(other.scan);
        self.spw.merge(other.spw);
        if let (Some(dst), Some(src)) = (&mut self.spw_channel, other.spw_channel) {
            for (spw, vec_src) in src {
                let vec_dst = dst.entry(spw).or_default();
                if vec_dst.len() < vec_src.len() {
                    vec_dst.resize(vec_src.len(), FlagCounts::default());
                }
                for (d, s) in vec_dst.iter_mut().zip(vec_src) {
                    d.add(s);
                }
            }
        }
        if let (Some(dst), Some(src)) = (&mut self.spw_correlation, other.spw_correlation) {
            for (k, v) in src {
                dst.entry(k).or_default().add(v);
            }
        }
        self.overall.add(other.overall);
    }

    fn into_breakdown(
        self,
        lookup: &Lookup<'_>,
        options: FlagSummaryOptions,
    ) -> FlagSummaryBreakdown {
        let mut out = FlagSummaryBreakdown::with_options(options);
        for (idx, counts) in self.antenna.into_iter().enumerate() {
            if counts.total > 0 {
                out.antenna
                    .entry(lookup.antenna[idx].clone())
                    .or_default()
                    .add(counts);
            }
        }
        if let (Some(dst), Some(src)) = (&mut out.antenna_scan, self.antenna_scan) {
            for ((ant_idx, scan), counts) in src {
                dst.entry(format!("{}:{scan}", lookup.antenna[ant_idx]))
                    .or_default()
                    .add(counts);
            }
        }
        self.array.write_into(&mut out.array);
        if let (Some(dst), Some(src)) = (&mut out.baseline, self.baseline) {
            for ((a1, a2), counts) in src {
                dst.entry(format!("{}&&{}", lookup.antenna[a1], lookup.antenna[a2]))
                    .or_default()
                    .add(counts);
            }
        }
        let corr_label = |ddid: i32, plane: usize| -> Cow<'_, str> {
            if lookup.calibration {
                Cow::Owned(format!("Sol{}", plane + 1))
            } else {
                Cow::Borrowed(
                    lookup
                        .ddid_correlations
                        .get(&ddid)
                        .and_then(|names| names.get(plane))
                        .map_or("??", String::as_str),
                )
            }
        };
        for ((ddid, plane), counts) in self.correlation {
            let name = corr_label(ddid, plane);
            out.correlation
                .entry(name.into_owned())
                .or_default()
                .add(counts);
        }
        for (idx, counts) in self.field.into_iter().enumerate() {
            if counts.total > 0 {
                out.field
                    .entry(lookup.field[idx].clone())
                    .or_default()
                    .add(counts);
            }
        }
        if self.calib_neg1_field.total > 0 {
            out.field
                .entry("-1".to_string())
                .or_default()
                .add(self.calib_neg1_field);
        }
        self.observation.write_into(&mut out.observation);
        self.scan.write_into(&mut out.scan);
        self.spw.write_into(&mut out.spw);
        if let Some(channels) = self.spw_channel {
            out.set_channel_counts(channels);
        }
        if let (Some(dst), Some(src)) = (&mut out.spw_correlation, self.spw_correlation) {
            for ((spw, ddid, plane), counts) in src {
                let name = corr_label(ddid, plane);
                dst.entry(format!("{spw}:{name}")).or_default().add(counts);
            }
        }
        out.overall = self.overall;
        out
    }
}

fn merge_breakdowns(dst: &mut FlagSummaryBreakdown, src: FlagSummaryBreakdown) {
    let merge_map = |d: &mut BTreeMap<String, FlagCounts>, s: BTreeMap<String, FlagCounts>| {
        for (k, v) in s {
            d.entry(k).or_default().add(v);
        }
    };
    merge_map(&mut dst.antenna, src.antenna);
    if let (Some(d), Some(s)) = (&mut dst.antenna_scan, src.antenna_scan) {
        merge_map(d, s);
    }
    merge_map(&mut dst.array, src.array);
    if let (Some(d), Some(s)) = (&mut dst.baseline, src.baseline) {
        merge_map(d, s);
    }
    merge_map(&mut dst.correlation, src.correlation);
    merge_map(&mut dst.field, src.field);
    merge_map(&mut dst.observation, src.observation);
    merge_map(&mut dst.scan, src.scan);
    merge_map(&mut dst.spw, src.spw);
    if let (Some(d), Some(s)) = (&mut dst.spw_channel, src.spw_channel) {
        merge_map(d, s);
    }
    if let (Some(d), Some(s)) = (&mut dst.spw_correlation, src.spw_correlation) {
        merge_map(d, s);
    }
    dst.overall.add(src.overall);
}

#[allow(clippy::too_many_arguments)]
fn add_row_acc(
    ms: &MeasurementSet,
    lookup: &Lookup<'_>,
    ids: &BlockIds,
    (slot, row): (usize, usize),
    flags: &ArrayD<bool>,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    chan_cache: &mut HashMap<(i32, usize), (Vec<usize>, bool)>,
    summary: &mut SummaryAcc,
) -> Result<(), FlaggingError> {
    let shape = flags.shape();
    let (correlations, channels) = (shape[0], shape.get(1).copied().unwrap_or(1));
    let ddid = ids.ddid[slot];
    let spw = if lookup.calibration {
        ddid
    } else {
        lookup.ddid_to_spw.get(&ddid).copied().ok_or_else(|| {
            invalid(
                ms,
                format!("row {row}: DATA_DESC_ID {ddid} has no spectral window"),
            )
        })?
    };
    let (selected, contiguous) =
        resolve_chan_cache(ms, spw, channels, channel_selections, chan_cache)?;
    let planes = lookup
        .correlation_selection
        .map(|selection| selection.planes(ddid));
    let all_planes = planes.is_none()
        || planes
            .is_some_and(|p| p.len() == correlations && p.iter().enumerate().all(|(i, &v)| i == v));
    let ddid_key = if lookup.calibration { -1 } else { ddid };
    let flat = flags.as_slice();

    let mut row_counts = FlagCounts::default();
    if contiguous
        && all_planes
        && let Some(flat) = flat
    {
        for plane in 0..correlations {
            let p_slice = &flat[plane * channels..(plane + 1) * channels];
            let flagged = p_slice.iter().filter(|&&b| b).count() as u64;
            let counts = FlagCounts {
                flagged,
                total: channels as u64,
            };
            if let Some(spw_corr) = &mut summary.spw_correlation {
                spw_corr
                    .entry((spw, ddid_key, plane))
                    .or_default()
                    .add(counts);
            }
            summary.add_correlation(ddid_key, plane, counts);
            row_counts.add(counts);
        }
        if let Some(spw_channel) = &mut summary.spw_channel {
            let vec = spw_channel.entry(spw).or_default();
            if vec.len() < channels {
                vec.resize(channels, FlagCounts::default());
            }
            for plane in 0..correlations {
                let p_slice = &flat[plane * channels..(plane + 1) * channels];
                for (dst, &b) in vec[..channels].iter_mut().zip(p_slice) {
                    dst.flagged += u64::from(b);
                }
            }
            let total = correlations as u64;
            for dst in &mut vec[..channels] {
                dst.total += total;
            }
        }
    } else {
        let mut active_planes = Vec::with_capacity(correlations);
        for plane in 0..correlations {
            if planes.is_none_or(|p| p.binary_search(&plane).is_ok()) {
                active_planes.push(plane);
            }
        }
        for &plane in &active_planes {
            let flagged = selected.iter().filter(|&&ch| flags[[plane, ch]]).count() as u64;
            let counts = FlagCounts {
                flagged,
                total: selected.len() as u64,
            };
            if let Some(spw_corr) = &mut summary.spw_correlation {
                spw_corr
                    .entry((spw, ddid_key, plane))
                    .or_default()
                    .add(counts);
            }
            summary.add_correlation(ddid_key, plane, counts);
            row_counts.add(counts);
        }
        if let Some(spw_channel) = &mut summary.spw_channel {
            let vec = spw_channel.entry(spw).or_default();
            if vec.len() < selected.len() {
                vec.resize(selected.len(), FlagCounts::default());
            }
            let total = active_planes.len() as u64;
            for (dst, &ch) in vec[..selected.len()].iter_mut().zip(selected.iter()) {
                let flagged = active_planes.iter().filter(|&&p| flags[[p, ch]]).count() as u64;
                dst.flagged += flagged;
                dst.total += total;
            }
        }
    }
    record_row_ids(ms, lookup, ids, (slot, row), spw, row_counts, summary)
}

fn record_row_ids(
    ms: &MeasurementSet,
    lookup: &Lookup<'_>,
    ids: &BlockIds,
    (slot, row): (usize, usize),
    spw: i32,
    row_counts: FlagCounts,
    summary: &mut SummaryAcc,
) -> Result<(), FlaggingError> {
    let ant_idx = |id: i32| -> Result<usize, FlaggingError> {
        usize::try_from(id)
            .ok()
            .filter(|&i| i < lookup.antenna.len())
            .ok_or_else(|| invalid(ms, format!("row {row}: no antenna {id}")))
    };
    let a1 = ant_idx(ids.antenna1[slot])?;
    let a2 = if lookup.calibration && ids.antenna2[slot] < 0 {
        a1
    } else {
        ant_idx(ids.antenna2[slot])?
    };
    summary.antenna[a1].add(row_counts);
    if a2 != a1 {
        summary.antenna[a2].add(row_counts);
    }
    if let Some(antenna_scan) = &mut summary.antenna_scan {
        let scan = ids.scan[slot];
        antenna_scan.entry((a1, scan)).or_default().add(row_counts);
        if a2 != a1 {
            antenna_scan.entry((a2, scan)).or_default().add(row_counts);
        }
    }
    if let Some(baseline) = &mut summary.baseline {
        baseline.entry((a1, a2)).or_default().add(row_counts);
    }
    let fid = ids.field[slot];
    if lookup.calibration && fid == -1 {
        summary.calib_neg1_field.add(row_counts);
    } else {
        let f_idx = usize::try_from(fid)
            .ok()
            .filter(|&i| i < lookup.field.len())
            .ok_or_else(|| invalid(ms, format!("row {row}: no field {fid}")))?;
        summary.field[f_idx].add(row_counts);
    }
    summary.array.add(ids.array[slot], row_counts);
    summary.observation.add(ids.observation[slot], row_counts);
    summary.scan.add(ids.scan[slot], row_counts);
    summary.spw.add(spw, row_counts);
    summary.overall.add(row_counts);
    Ok(())
}

fn invalid(ms: &MeasurementSet, reason: String) -> FlaggingError {
    FlaggingError::MutateFlags {
        path: display_ms_path(ms),
        reason,
    }
}
