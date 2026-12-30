// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only MSv4 selection and visibility queries for the `ms` tool (#1055).

mod getdata;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_coordinates::StokesType;
use casa_core::{Correlation, RecordField, RecordValue};
use casa_ms::MsSelection;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::observation_io::{Msv4SummarySource, OpenOptions, open as open_observation};
use casa_ms::selection::MsSelectionIndices;
use casa_mstransform::tool_visibility::VisibilityChannels;
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldSelection, Grouping,
    Observation, ObservationError, PartitionId, ReadEvent, Roles, TimeSelection, VisibilityBatch,
    WeightRequest,
};
use pyo3::PyResult;

use super::attachment::{msv4_error, unsupported_msv4};
use super::runtime_error;
use super::selection_record::{RecordSelector, integer_items, integer_items_as, real_items};
use crate::convert::value::CasaValue;

#[derive(Default)]
pub(super) struct Msv4SelectionState {
    pub(super) path: PathBuf,
    pub(super) selection_clauses: Vec<MsSelection>,
    pub(super) field_ids: Option<BTreeSet<i32>>,
    pub(super) scan_numbers: Option<BTreeSet<i32>>,
    pub(super) datadescids: Option<BTreeSet<i64>>,
    pub(super) channels: Option<VisibilityChannels>,
    pub(super) wanted_pol: Option<Vec<String>>,
    pub(super) antenna1_ids: Option<BTreeSet<i32>>,
    pub(super) antenna2_ids: Option<BTreeSet<i32>>,
    ifr_pairs: Option<BTreeSet<(i32, i32)>>,
    pub(super) exact_times: Option<Vec<f64>>,
    pub(super) exact_rows: Option<BTreeSet<usize>>,
    pub(super) time_range_s: Option<(f64, f64)>,
    pub(super) uvw_bounds: [Option<(f64, f64)>; 3],
    pub(super) active_indices: MsSelectionIndices,
    pub(super) parsed_indices: Option<MsSelectionIndices>,
    pub(super) error: Option<String>,
}

impl Msv4SelectionState {
    pub(super) fn new(path: PathBuf) -> Self {
        Self {
            path,
            ..Self::default()
        }
    }

    pub(super) fn reset(&mut self) {
        let path = std::mem::take(&mut self.path);
        *self = Self::new(path);
    }

    fn verify_source(&self, name: &Path, reader: &Msv4SummarySource) -> PyResult<Catalogue> {
        let source = reader.catalogue_attachment(name).map_err(msv4_error)?;
        Ok(source.catalogue().map_err(msv4_error)?.clone())
    }

    pub(super) fn has_selection(&self) -> bool {
        !self.selection_clauses.is_empty()
            || self.field_ids.is_some()
            || self.scan_numbers.is_some()
            || self.datadescids.is_some()
            || self.antenna1_ids.is_some()
            || self.antenna2_ids.is_some()
            || self.ifr_pairs.is_some()
            || self.exact_times.is_some()
            || self.exact_rows.is_some()
            || self.time_range_s.is_some()
            || self.uvw_bounds.iter().any(Option::is_some)
    }

    fn needs_uvw(&self) -> bool {
        self.selection_clauses.iter().any(|c| c.uvrange.is_some())
            || self.uvw_bounds.iter().any(Option::is_some)
    }

    fn needs_scan(&self) -> bool {
        self.selection_clauses
            .iter()
            .any(|c| c.scan.is_some() || c.intent.is_some())
            || self.scan_numbers.is_some()
    }

    pub(super) fn nrow(
        &self,
        name: &Path,
        reader: &Msv4SummarySource,
        selected: bool,
    ) -> PyResult<usize> {
        let source = reader.catalogue_attachment(name).map_err(msv4_error)?;
        if !selected || !self.has_selection() {
            return source
                .row_count(true, true)
                .map(|count| count as usize)
                .map_err(msv4_error);
        }
        let observation = reader.open_matching_observation(name).map_err(msv4_error)?;
        let Some(resolved) = resolve_for_state(self, &observation)? else {
            return Ok(0);
        };
        let roles = Roles {
            weights: true,
            uvw: self.needs_uvw(),
            scan: self.needs_scan(),
            values: false,
            flags: false,
            time_centroid: false,
            interval: false,
            exposure: false,
        };
        let mut count = 0usize;
        let mut acquired = 0usize;
        for &pid in resolved.channels_by_partition.keys() {
            let entry = observation.catalogue().partition(pid);
            if entry.frequencies_hz.is_empty() || entry.correlations.is_empty() {
                continue;
            }
            let request = partition_request(pid, entry.frequencies_hz.len(), roles);
            let mut traversal = observation.bind_read(&request).map_err(msv4_error)?;
            let mut buffers = BatchBuffers::default();
            while let Some(event) = traversal.next(&mut buffers).map_err(msv4_error)? {
                let ReadEvent::Batch(batch) = event else {
                    continue;
                };
                self.visit_batch(&batch, &resolved, pid, |_| {
                    let keep = self
                        .exact_rows
                        .as_ref()
                        .is_none_or(|rows| rows.contains(&acquired));
                    acquired += 1;
                    if keep {
                        count += 1;
                    }
                    Ok(())
                })?;
            }
        }
        Ok(count)
    }

    pub(super) fn select_init(
        &mut self,
        name: &Path,
        reader: &Msv4SummarySource,
        datadescid: i64,
        reset: bool,
    ) -> PyResult<bool> {
        let catalogue = self.verify_source(name, reader)?;
        if reset {
            self.reset();
            return Ok(true);
        }
        if datadescid < 0 {
            return Err(runtime_error(
                "The data description id must be a list of positive integers",
            ));
        }
        let dds = data_descriptions(&catalogue);
        if (datadescid as usize) >= dds.len() {
            return Err(runtime_error(format!(
                "Data description ID {datadescid} is out of range"
            )));
        }
        intersect_set(&mut self.datadescids, vec![datadescid]);
        self.channels = None;
        self.wanted_pol = None;
        self.parsed_indices = None;
        Ok(!self.datadescids.as_ref().is_some_and(BTreeSet::is_empty))
    }

    pub(super) fn msselect(
        &mut self,
        name: &Path,
        reader: &Msv4SummarySource,
        request: Option<MsSelection>,
        onlyparse: bool,
    ) -> PyResult<bool> {
        self.verify_source(name, reader)?;
        let Some(request) = request else {
            self.error = None;
            return Ok(false);
        };
        check_supported_msselect(&request, "ms.msselect")?;
        let observation = reader.open_matching_observation(name).map_err(msv4_error)?;
        let dds = data_descriptions(observation.catalogue());
        let resolved = match resolve_clause(&observation, &request, &dds) {
            Ok(resolved) => resolved,
            Err(error) => {
                self.error = Some(error.to_string());
                return Ok(false);
            }
        };
        let indices = build_selection_indices(observation.catalogue(), &request, &resolved, &dds);
        self.error = None;
        if onlyparse {
            self.parsed_indices = Some(indices);
            return Ok(true);
        }
        self.parsed_indices = None;
        merge_selection_indices(&mut self.active_indices, &request, indices);
        self.selection_clauses.push(request);
        match resolve_for_state(self, &observation) {
            Ok(Some(_)) => Ok(true),
            Ok(None) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(super) fn select_record(
        &mut self,
        name: &Path,
        reader: &Msv4SummarySource,
        record: RecordValue,
    ) -> PyResult<bool> {
        let catalogue = self.verify_source(name, reader)?;
        let mut fields = record.into_fields();
        if fields.is_empty() {
            return Ok(true);
        }
        fields.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        let mut selected = true;
        for field in fields {
            selected &= self.apply_record_field(&catalogue, field)?;
        }
        Ok(selected && self.nrow(name, reader, true)? > 0)
    }

    fn apply_record_field(&mut self, catalogue: &Catalogue, field: RecordField) -> PyResult<bool> {
        let label = field.name.to_ascii_uppercase();
        let selector = RecordSelector::from_label(&label).expect("converted selection field");
        match selector {
            RecordSelector::ScalarIds => {
                let ids = integer_items(&field)?;
                match label.as_str() {
                    "ARRAY_ID" | "FEED1" | "FEED2" => {
                        Err(unsupported_msv4("array or feed selection in ms.select"))
                    }
                    "FIELD_ID" => {
                        intersect_set(&mut self.field_ids, ids);
                        Ok(!self.field_ids.as_ref().is_some_and(BTreeSet::is_empty))
                    }
                    "SCAN_NUMBER" => {
                        intersect_set(&mut self.scan_numbers, ids);
                        Ok(!self.scan_numbers.as_ref().is_some_and(BTreeSet::is_empty))
                    }
                    "DATA_DESC_ID" => {
                        let dds = data_descriptions(catalogue);
                        let valid: Vec<i64> = ids
                            .into_iter()
                            .filter(|&id| id >= 0 && (id as usize) < dds.len())
                            .map(i64::from)
                            .collect();
                        if valid.is_empty() {
                            self.datadescids = Some(BTreeSet::new());
                            return Ok(false);
                        }
                        intersect_set(&mut self.datadescids, valid);
                        Ok(!self.datadescids.as_ref().is_some_and(BTreeSet::is_empty))
                    }
                    "ANTENNA1" => {
                        intersect_set(&mut self.antenna1_ids, ids);
                        Ok(!self.antenna1_ids.as_ref().is_some_and(BTreeSet::is_empty))
                    }
                    "ANTENNA2" => {
                        intersect_set(&mut self.antenna2_ids, ids);
                        Ok(!self.antenna2_ids.as_ref().is_some_and(BTreeSet::is_empty))
                    }
                    _ => Ok(true),
                }
            }
            RecordSelector::Rows => {
                let rows = integer_items(&field)?
                    .into_iter()
                    .filter_map(|id| usize::try_from(id).ok())
                    .collect();
                intersect_set(&mut self.exact_rows, rows);
                Ok(self.exact_rows.as_ref().is_none_or(|rows| !rows.is_empty()))
            }
            RecordSelector::IfrNumber => {
                let pairs = integer_items_as(&field, |value| {
                    let number = value as i32;
                    ifr_pair(number / 1000, number % 1000)
                })?;
                intersect_set(&mut self.ifr_pairs, pairs);
                Ok(!self.ifr_pairs.as_ref().is_some_and(BTreeSet::is_empty))
            }
            RecordSelector::Times => {
                let times = real_items(&field)?;
                let filtered: Vec<f64> = match &self.exact_times {
                    Some(prev) => prev
                        .iter()
                        .copied()
                        .filter(|&t| times.iter().any(|&n| (t - n).abs() <= 1e-6))
                        .collect(),
                    None => times,
                };
                let non_empty = !filtered.is_empty();
                self.exact_times = Some(filtered);
                Ok(non_empty)
            }
            RecordSelector::Time | RecordSelector::UvDistance | RecordSelector::Uvw(_) => {
                let values = real_items(&field)?;
                let &[lower, upper] = values.as_slice() else {
                    return Ok(false);
                };
                match selector {
                    RecordSelector::Time => {
                        let range = match self.time_range_s {
                            Some((prev_lo, prev_hi)) => (prev_lo.max(lower), prev_hi.min(upper)),
                            None => (lower, upper),
                        };
                        self.time_range_s = Some(range);
                        Ok(range.0 <= range.1)
                    }
                    RecordSelector::UvDistance => {
                        self.selection_clauses.push(MsSelection {
                            uvrange: Some(format!("{lower}~{upper}")),
                            ..MsSelection::default()
                        });
                        Ok(lower <= upper)
                    }
                    RecordSelector::Uvw(axis) => {
                        let slot = &mut self.uvw_bounds[axis - 1];
                        let range = match *slot {
                            Some((prev_lo, prev_hi)) => (prev_lo.max(lower), prev_hi.min(upper)),
                            None => (lower, upper),
                        };
                        *slot = Some(range);
                        Ok(range.0 <= range.1)
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    pub(super) fn select_channel(
        &mut self,
        name: &Path,
        reader: &Msv4SummarySource,
        nchan: i64,
        start: i64,
        width: i64,
        inc: i64,
    ) -> PyResult<bool> {
        let observation = reader.open_matching_observation(name).map_err(msv4_error)?;
        if nchan < 1 || start < 0 || width < 1 || inc < 1 {
            return Ok(false);
        }
        let channels = resolve_for_state(self, &observation)?
            .and_then(|resolved| resolved.channels_by_partition.keys().next().copied())
            .map_or(0, |pid| {
                observation.catalogue().partition(pid).frequencies_hz.len()
            });
        if channels == 0 {
            return Err(runtime_error(
                "MSIter::construct - Input MeasurementSet has zero selected rows",
            ));
        }
        let Some(selection) = VisibilityChannels::new(nchan, start, width, inc, channels) else {
            return Ok(false);
        };
        self.channels = Some(selection);
        Ok(true)
    }

    pub(super) fn select_polarization(
        &mut self,
        name: &Path,
        reader: &Msv4SummarySource,
        wanted: &[String],
    ) -> PyResult<bool> {
        let catalogue = self.verify_source(name, reader)?;
        if wanted.is_empty() {
            self.wanted_pol = None;
            return Ok(true);
        }
        let mut parsed = Vec::with_capacity(wanted.len());
        for label in wanted {
            let Some(stokes) =
                StokesType::from_name(label).filter(|kind| *kind != StokesType::Undefined)
            else {
                return Ok(false);
            };
            // CASA selects each stored correlation once, in first-requested order.
            let name = stokes.name();
            if !parsed.iter().any(|known| known == name) {
                parsed.push(name.to_owned());
            }
        }
        let dds = data_descriptions(&catalogue);
        for partition in &catalogue.partitions {
            if let Some(allowed) = &self.datadescids {
                let ddid = dd_index(&dds, partition) as i64;
                if !allowed.contains(&ddid) {
                    continue;
                }
            }
            for label in &parsed {
                if !partition
                    .correlations
                    .iter()
                    .any(|c| c.label().eq_ignore_ascii_case(label))
                {
                    return Err(unsupported_msv4(&format!(
                        "ms.selectpolarization({label}) Stokes conversion on MSv4"
                    )));
                }
            }
        }
        self.wanted_pol = Some(parsed);
        Ok(true)
    }

    pub(super) fn selected_indices_record(&self) -> PyResult<CasaValue> {
        if let Some(error) = &self.error {
            return Err(runtime_error(error));
        }
        Ok(super::selection_indices::index_record(
            self.parsed_indices.as_ref().unwrap_or(&self.active_indices),
            true,
        ))
    }

    pub(super) fn getdata(
        &self,
        name: &Path,
        reader: &Msv4SummarySource,
        items: &[String],
        increment: i64,
        ifraxis: bool,
        average: bool,
    ) -> PyResult<CasaValue> {
        getdata::run_getdata(self, name, reader, items, increment, ifraxis, average)
    }

    fn resolve_selection(
        &self,
        observation: &dyn Observation,
    ) -> Result<Option<ResolvedMsv4>, ObservationError> {
        if self.datadescids.as_ref().is_some_and(BTreeSet::is_empty)
            || self.field_ids.as_ref().is_some_and(BTreeSet::is_empty)
            || self.scan_numbers.as_ref().is_some_and(BTreeSet::is_empty)
            || self.antenna1_ids.as_ref().is_some_and(BTreeSet::is_empty)
            || self.antenna2_ids.as_ref().is_some_and(BTreeSet::is_empty)
            || self.ifr_pairs.as_ref().is_some_and(BTreeSet::is_empty)
            || self.exact_times.as_ref().is_some_and(Vec::is_empty)
            || self.exact_rows.as_ref().is_some_and(BTreeSet::is_empty)
            || self.time_range_s.is_some_and(|(lo, hi)| lo > hi)
            || self
                .uvw_bounds
                .iter()
                .any(|b| b.is_some_and(|(lo, hi)| lo > hi))
        {
            return Ok(None);
        }

        let catalogue = observation.catalogue();
        let dds = data_descriptions(catalogue);
        let clauses: Vec<ObservationSelection> = if self.selection_clauses.is_empty() {
            vec![ObservationSelection::resolve(
                observation,
                "",
                &MsSelection::default(),
            )?]
        } else {
            let mut out = Vec::with_capacity(self.selection_clauses.len());
            for clause in &self.selection_clauses {
                let spw = clause.spw.as_deref().unwrap_or("");
                out.push(ObservationSelection::resolve(observation, spw, clause)?);
            }
            out
        };

        let mut channels_by_partition: BTreeMap<PartitionId, Vec<usize>> = BTreeMap::new();
        let mut baselines_by_partition: BTreeMap<PartitionId, Vec<usize>> = BTreeMap::new();
        let mut dd_by_partition: BTreeMap<PartitionId, i32> = BTreeMap::new();

        for (idx, partition) in catalogue.partitions.iter().enumerate() {
            let pid = PartitionId(idx as u32);
            let ddid = dd_index(&dds, partition);
            if let Some(allowed) = &self.datadescids
                && !allowed.contains(&i64::from(ddid))
            {
                continue;
            }
            let Some(chans) = intersect_partition_lists(
                clauses.iter().map(|c| c.channels_by_partition.get(&pid)),
            ) else {
                continue;
            };
            let Some(mut bls) = intersect_partition_lists(
                clauses.iter().map(|c| c.baselines_by_partition.get(&pid)),
            ) else {
                continue;
            };
            if let Some(pairs) = &self.ifr_pairs {
                bls.retain(|&idx| {
                    let bl = partition.baselines[idx];
                    !bl.is_auto()
                        && pairs.contains(&ifr_pair(bl.antenna1.0 as i32, bl.antenna2.0 as i32))
                });
            }
            if chans.is_empty() || bls.is_empty() {
                continue;
            }
            channels_by_partition.insert(pid, chans);
            baselines_by_partition.insert(pid, bls);
            dd_by_partition.insert(pid, ddid);
        }

        if channels_by_partition.is_empty() {
            return Ok(None);
        }

        Ok(Some(ResolvedMsv4 {
            clauses,
            channels_by_partition,
            baselines_by_partition,
            dd_by_partition,
        }))
    }

    pub(super) fn visit_batch<'a>(
        &self,
        batch: &VisibilityBatch<'a>,
        resolved: &ResolvedMsv4,
        pid: PartitionId,
        mut on_row: impl FnMut(SelectedSample) -> PyResult<()>,
    ) -> PyResult<()> {
        let origin_s = batch.time.origin().as_mjd() * 86_400.0;
        let per_time = batch.samples_per_time();
        let baseline_indices = resolved
            .baselines_by_partition
            .get(&pid)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for t in 0..batch.times() {
            let field_id = batch.field[t];
            if !resolved.clauses.iter().all(|c| c.field_selected(field_id))
                || self
                    .field_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&(field_id.0 as i32)))
            {
                continue;
            }
            let scan_id = batch.scan.map(|scan| scan[t]);
            if !scan_matches(
                batch.catalogue,
                pid,
                scan_id,
                &resolved.clauses,
                &self.scan_numbers,
            ) {
                continue;
            }
            let mjd_seconds = origin_s + batch.time.offsets_s()[t];
            if !resolved
                .clauses
                .iter()
                .all(|c| c.time_selected(mjd_seconds))
                || self
                    .time_range_s
                    .is_some_and(|(lo, hi)| mjd_seconds < lo || mjd_seconds > hi)
                || self.exact_times.as_ref().is_some_and(|times| {
                    !times
                        .iter()
                        .any(|&target| (mjd_seconds - target).abs() <= 1e-6)
                })
            {
                continue;
            }
            for &b_idx in baseline_indices {
                let sample = t * per_time + b_idx;
                if !sample_is_acquired(batch, sample) {
                    continue;
                }
                let baseline = batch.baselines[b_idx];
                let a1 = baseline.antenna1.0 as i32;
                let a2 = baseline.antenna2.0 as i32;
                if self
                    .antenna1_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&a1))
                    || self
                        .antenna2_ids
                        .as_ref()
                        .is_some_and(|ids| !ids.contains(&a2))
                {
                    continue;
                }
                let uvw = batch.group.uvw.map(|uvw| {
                    let row = uvw.metres();
                    [row[[sample, 0]], row[[sample, 1]], row[[sample, 2]]]
                });
                if let Some(xyz) = uvw
                    && (!resolved
                        .clauses
                        .iter()
                        .all(|c| c.uv_selected(pid, xyz[0], xyz[1]))
                        || self.uvw_bounds.iter().enumerate().any(|(axis, b)| {
                            b.is_some_and(|(lo, hi)| xyz[axis] < lo || xyz[axis] > hi)
                        }))
                {
                    continue;
                }
                on_row(SelectedSample {
                    sample,
                    mjd_seconds,
                    baseline,
                    field_id,
                    scan_id,
                    uvw,
                })?;
            }
        }
        Ok(())
    }
}

// CASA interprets IFR_NUMBER as the cross-only selector A&B. Only the
// selection key is symmetric; the stored order determines UVW and visibility.
fn ifr_pair(a: i32, b: i32) -> (i32, i32) {
    (a.min(b), a.max(b))
}

fn scan_matches(
    catalogue: &Catalogue,
    pid: PartitionId,
    scan_id: Option<casa_observation::ScanId>,
    clauses: &[ObservationSelection],
    scan_numbers: &Option<BTreeSet<i32>>,
) -> bool {
    let needs_clause_scan = clauses
        .iter()
        .any(|c| c.scan_ranges.is_some() || c.intents.is_some());
    match scan_id {
        Some(sid) => {
            if !clauses.iter().all(|c| {
                c.scan_selected(catalogue, sid) && c.scan_intent_selected(catalogue, pid, sid)
            }) {
                return false;
            }
            if let Some(allowed) = scan_numbers {
                let Some(num) = catalogue.scans[sid.0 as usize].number else {
                    return false;
                };
                if !allowed.contains(&num) {
                    return false;
                }
            }
            true
        }
        None => !needs_clause_scan && scan_numbers.is_none(),
    }
}

pub(super) fn resolve_for_state(
    state: &Msv4SelectionState,
    observation: &dyn Observation,
) -> PyResult<Option<ResolvedMsv4>> {
    match state.resolve_selection(observation) {
        Ok(resolved) => Ok(resolved),
        Err(ObservationError::InvalidRequest { reason })
            if reason.contains("MSSelectionNullSelection") =>
        {
            Ok(None)
        }
        Err(error) => Err(msv4_error(error)),
    }
}

pub(super) fn msseltoindex_msv4(
    path: &Path,
    request: &MsSelection,
) -> PyResult<MsSelectionIndices> {
    check_supported_msselect(request, "ms.msseltoindex")?;
    let observation = open_observation(path, &OpenOptions::default()).map_err(msv4_error)?;
    let dds = data_descriptions(observation.catalogue());
    let resolved = resolve_clause(observation.as_ref(), request, &dds).map_err(msv4_error)?;
    Ok(build_selection_indices(
        observation.catalogue(),
        request,
        &resolved,
        &dds,
    ))
}

fn check_supported_msselect(request: &MsSelection, context: &str) -> PyResult<()> {
    if request
        .msselect
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(unsupported_msv4(&format!("TaQL expressions in {context}")));
    }
    if request
        .array
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty() && s.trim() != "*")
    {
        return Err(unsupported_msv4(&format!("array selection in {context}")));
    }
    if request
        .feed
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty() && s.trim() != "*")
    {
        return Err(unsupported_msv4(&format!("feed selection in {context}")));
    }
    Ok(())
}

pub(super) struct SelectedSample {
    pub(super) sample: usize,
    pub(super) mjd_seconds: f64,
    pub(super) baseline: casa_observation::OrderedBaseline,
    pub(super) field_id: casa_observation::FieldId,
    pub(super) scan_id: Option<casa_observation::ScanId>,
    pub(super) uvw: Option<[f64; 3]>,
}

pub(super) struct ResolvedMsv4 {
    pub(super) clauses: Vec<ObservationSelection>,
    pub(super) channels_by_partition: BTreeMap<PartitionId, Vec<usize>>,
    pub(super) baselines_by_partition: BTreeMap<PartitionId, Vec<usize>>,
    pub(super) dd_by_partition: BTreeMap<PartitionId, i32>,
}

struct ClauseResolved {
    selection: ObservationSelection,
    dd_by_partition: BTreeMap<PartitionId, i32>,
}

pub(super) fn partition_request(pid: PartitionId, channels: usize, roles: Roles) -> AccessRequest {
    AccessRequest {
        partitions: vec![pid],
        data_group: "base".into(),
        roles,
        weights: WeightRequest::Stored,
        channels: 0..channels,
        times: TimeSelection::All,
        fields: FieldSelection::All,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: casa_ms::TARGET_BATCH_BYTES,
    }
}

fn sample_is_acquired(batch: &VisibilityBatch<'_>, sample: usize) -> bool {
    let Some(weights) = batch.group.weights else {
        return true;
    };
    let row = weights.slice(ndarray::s![sample, .., ..]);
    row.iter().any(|w| w.is_finite())
}

fn data_descriptions(catalogue: &Catalogue) -> Vec<(u32, Vec<Correlation>)> {
    let mut pairs: BTreeSet<(u32, Vec<Correlation>)> = BTreeSet::new();
    for partition in &catalogue.partitions {
        pairs.insert((partition.window.0, partition.correlations.clone()));
    }
    pairs.into_iter().collect()
}

fn dd_index(dds: &[(u32, Vec<Correlation>)], entry: &casa_observation::PartitionEntry) -> i32 {
    dds.iter()
        .position(|(w, c)| *w == entry.window.0 && c == &entry.correlations)
        .unwrap_or(0) as i32
}

fn resolve_clause(
    observation: &dyn Observation,
    request: &MsSelection,
    dds: &[(u32, Vec<Correlation>)],
) -> Result<ClauseResolved, ObservationError> {
    let spw = request.spw.as_deref().unwrap_or("");
    let selection = ObservationSelection::resolve(observation, spw, request)?;
    let dd_by_partition = selection
        .channels_by_partition
        .keys()
        .map(|&pid| {
            let entry = observation.catalogue().partition(pid);
            (pid, dd_index(dds, entry))
        })
        .collect();
    Ok(ClauseResolved {
        selection,
        dd_by_partition,
    })
}

fn intersect_partition_lists<'a>(
    mut iter: impl Iterator<Item = Option<&'a Vec<usize>>>,
) -> Option<Vec<usize>> {
    let first = iter.next()??.clone();
    let mut current: BTreeSet<usize> = first.into_iter().collect();
    for next_opt in iter {
        let next: BTreeSet<usize> = next_opt?.iter().copied().collect();
        current.retain(|item| next.contains(item));
    }
    Some(current.into_iter().collect())
}

fn channel_runs(win: i32, chans: &BTreeSet<usize>, out: &mut Vec<[i32; 4]>) {
    let list: Vec<usize> = chans.iter().copied().collect();
    let mut i = 0;
    while i < list.len() {
        let first = list[i];
        if i + 1 >= list.len() {
            out.push([win, first as i32, first as i32, 1]);
            break;
        }
        let step = list[i + 1] - first;
        let mut last = list[i + 1];
        let mut j = i + 2;
        while j < list.len() && list[j] - last == step {
            last = list[j];
            j += 1;
        }
        out.push([win, first as i32, last as i32, step as i32]);
        i = j;
    }
}

fn build_selection_indices(
    catalogue: &Catalogue,
    request: &MsSelection,
    resolved: &ClauseResolved,
    dds: &[(u32, Vec<Correlation>)],
) -> MsSelectionIndices {
    let mut indices = MsSelectionIndices::default();
    if request.field.is_some()
        && let Some(fields) = &resolved.selection.fields
    {
        indices.field = fields.iter().map(|id| id.0 as i32).collect();
    }
    if request.scan.is_some()
        && let Some(ranges) = &resolved.selection.scan_ranges
    {
        let mut scans = BTreeSet::new();
        for scan in &catalogue.scans {
            if let Some(n) = scan.number
                && ranges.iter().any(|&(a, b)| n >= a && n <= b)
            {
                scans.insert(n);
            }
        }
        indices.scan = scans.into_iter().collect();
    }
    if request.observation.is_some()
        && let Some(obs) = &resolved.selection.observations
    {
        indices.observation = obs.iter().map(|id| id.0 as i32).collect();
    }
    if request.antenna.is_some() {
        let mut a1 = BTreeSet::new();
        let mut a2 = BTreeSet::new();
        let mut baselines = BTreeSet::new();
        for (&pid, b_indices) in &resolved.selection.baselines_by_partition {
            let entry = catalogue.partition(pid);
            for &b in b_indices {
                let bl = entry.baselines[b];
                let pair = [bl.antenna1.0 as i32, bl.antenna2.0 as i32];
                a1.insert(pair[0]);
                a2.insert(pair[1]);
                baselines.insert(pair);
            }
        }
        indices.antenna1 = a1.into_iter().collect();
        indices.antenna2 = a2.into_iter().collect();
        indices.baselines = Some(baselines.into_iter().collect());
    }
    if request.spw.is_some() {
        let mut spws = BTreeSet::new();
        let mut channels_by_spw: BTreeMap<i32, BTreeSet<usize>> = BTreeMap::new();
        for (&pid, chans) in &resolved.selection.channels_by_partition {
            let win = catalogue.partition(pid).window.0 as i32;
            spws.insert(win);
            channels_by_spw
                .entry(win)
                .or_default()
                .extend(chans.iter().copied());
        }
        indices.spw = spws.into_iter().collect();
        for (win, chans) in channels_by_spw {
            channel_runs(win, &chans, &mut indices.channel);
        }
        indices.spwdd = resolved
            .dd_by_partition
            .values()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
    }
    if request.correlation.is_some() {
        indices.poldd = resolved
            .selection
            .channels_by_partition
            .keys()
            .map(|pid| dd_index(dds, catalogue.partition(*pid)))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
    }
    indices
}

fn intersect_vec<T: Ord + Copy>(dst: &mut Vec<T>, has_new: bool, src: Vec<T>) {
    if !has_new {
        return;
    }
    if dst.is_empty() {
        *dst = src;
        return;
    }
    let keep: BTreeSet<T> = src.into_iter().collect();
    dst.retain(|item| keep.contains(item));
}

fn merge_selection_indices(
    dst: &mut MsSelectionIndices,
    request: &MsSelection,
    src: MsSelectionIndices,
) {
    intersect_vec(&mut dst.field, request.field.is_some(), src.field);
    intersect_vec(&mut dst.scan, request.scan.is_some(), src.scan);
    intersect_vec(
        &mut dst.observation,
        request.observation.is_some(),
        src.observation,
    );
    intersect_vec(&mut dst.antenna1, request.antenna.is_some(), src.antenna1);
    intersect_vec(&mut dst.antenna2, request.antenna.is_some(), src.antenna2);
    if let Some(new_baselines) = src.baselines {
        let keep: BTreeSet<[i32; 2]> = new_baselines.into_iter().collect();
        dst.baselines = Some(match dst.baselines.take() {
            Some(prev) => prev.into_iter().filter(|b| keep.contains(b)).collect(),
            None => keep.into_iter().collect(),
        });
    }
    intersect_vec(&mut dst.spw, request.spw.is_some(), src.spw);
    intersect_vec(&mut dst.spwdd, request.spw.is_some(), src.spwdd);
    intersect_vec(&mut dst.poldd, request.correlation.is_some(), src.poldd);
    if request.spw.is_some() {
        dst.channel = src.channel;
    }
}

fn intersect_set<T: Ord + Copy>(slot: &mut Option<BTreeSet<T>>, next: Vec<T>) {
    let incoming: BTreeSet<T> = next.into_iter().collect();
    match slot {
        Some(existing) => *existing = existing.intersection(&incoming).copied().collect(),
        None => *slot = Some(incoming),
    }
}
