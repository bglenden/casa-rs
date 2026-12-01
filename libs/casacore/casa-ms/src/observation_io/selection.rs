// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared store-agnostic CASA selection resolution against an [`Observation`]'s
//! [`Catalogue`] and partition grids, reused by both flagging and transform
//! consumers (#1055).

use std::collections::{BTreeMap, BTreeSet};

use casa_core::Correlation;
use casa_core::measures::{EpochView, MjdHighPrec};
use casa_observation::{
    AntennaId, Catalogue, FieldId, Observation, ObservationError, ObservationId, OrderedBaseline,
    PartitionId, ScanId,
};
use ndarray::ArrayView1;

use super::update::request_error;
use crate::selection::parser::{
    FieldSelectorRow, TimeBound, parse_time_bounds, resolve_field_selector_rows,
};
use crate::selection::syntax::{
    IntentSelector, parse_intent_selector, parse_numeric_id_selector, parse_numeric_row_id_ranges,
    parse_spw_selector,
};
use crate::selection::{
    MsSelection, UvDistanceInterval, flagdata_lexer_prefix, parse_uv_distance_intervals,
};

/// Resolved store-agnostic selection over an [`Observation`].
#[derive(Clone, Debug)]
pub struct ObservationSelection {
    /// Selected fields (`None` = all).
    pub fields: Option<BTreeSet<FieldId>>,
    /// Selected inclusive numeric scan intervals (`None` = all).
    pub scan_ranges: Option<Vec<(i32, i32)>>,
    /// Selected observing session IDs (`None` = all).
    pub observations: Option<BTreeSet<ObservationId>>,
    /// Selected intent matchers (`None` = all).
    pub intents: Option<Vec<IntentSelector>>,
    /// Resolved channel indices (sorted, unique) per selected partition.
    pub channels_by_partition: BTreeMap<PartitionId, Vec<usize>>,
    /// Selected baseline indices (indices into `partition.baselines`) per partition.
    pub baselines_by_partition: BTreeMap<PartitionId, Vec<usize>>,
    /// Selected correlation indices (indices into `partition.correlations`) per partition (`None` = all).
    pub correlations_by_partition: Option<BTreeMap<PartitionId, Vec<usize>>>,
    /// Optional UV-distance intervals in metres or wavelengths (`None` = all).
    pub uv_intervals: Option<Vec<UvDistanceInterval>>,
    /// Reference wavelength in metres per partition (`SPEED_OF_LIGHT / ref_freq_hz`).
    pub partition_lambda_m: BTreeMap<PartitionId, f64>,
    /// Optional time bounds in MJD seconds (`None` = all).
    time_bounds: Option<Vec<TimeBound>>,
}

impl ObservationSelection {
    /// Resolve CASA selection strings (`spw`, `selection`) against `observation`.
    ///
    /// # Errors
    /// Invalid selector syntax or an empty match when a selector is specified.
    pub fn resolve(
        observation: &dyn Observation,
        spw: &str,
        selection: &MsSelection,
    ) -> Result<Self, ObservationError> {
        let catalogue = observation.catalogue();
        if selection
            .array
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && s.trim() != "*")
        {
            return Err(request_error(
                "array selection is unavailable on MSv4 stores without ARRAY_ID (#1055)",
            ));
        }
        if selection
            .feed
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && s.trim() != "*")
        {
            return Err(request_error(
                "feed selection is unsupported on the observation boundary (#1055)",
            ));
        }
        if selection
            .msselect
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(ObservationError::Unsupported {
                what: "TaQL msselect expressions on MSv4 observations (#1055)",
            });
        }

        let fields = resolve_fields(catalogue, selection.field.as_deref())?;
        let scan_ranges = resolve_scan_ranges(selection.scan.as_deref())?;
        let observations = resolve_observations(catalogue, selection.observation.as_deref())?;
        let intents = selection
            .intent
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "*")
            .map(parse_intent_selector);
        let uv_intervals = selection
            .uvrange
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "*")
            .map(parse_uv_distance_intervals)
            .transpose()
            .map_err(|e| request_error(e.to_string()))?;

        let mut channels_by_partition = resolve_spw_channels(catalogue, spw)?;
        if channels_by_partition.is_empty() {
            return Err(empty_selection());
        }

        let baselines_by_partition = resolve_baselines(
            catalogue,
            &channels_by_partition.keys().copied().collect::<Vec<_>>(),
            selection.antenna.as_deref(),
        )?;
        channels_by_partition.retain(|pid, _| baselines_by_partition.contains_key(pid));
        if channels_by_partition.is_empty() {
            return Err(empty_selection());
        }

        let correlations_by_partition = resolve_correlations(
            catalogue,
            &channels_by_partition.keys().copied().collect::<Vec<_>>(),
            selection.correlation.as_deref(),
        )?;
        if let Some(corrs) = &correlations_by_partition {
            channels_by_partition.retain(|pid, _| corrs.contains_key(pid));
            if channels_by_partition.is_empty() {
                return Err(empty_selection());
            }
        }

        // Filter partitions by observation/field/scan/intent membership where decidable statically.
        channels_by_partition.retain(|&pid, _| {
            let entry = catalogue.partition(pid);
            let obs_ok = observations
                .as_ref()
                .is_none_or(|ids| ids.contains(&entry.observation));
            let field_ok = fields
                .as_ref()
                .is_none_or(|ids| entry.fields.iter().any(|f| ids.contains(f)));
            let scan_ok = scan_ranges.as_ref().is_none_or(|ranges| {
                entry.scans.iter().any(|s| {
                    catalogue.scans[s.0 as usize]
                        .number
                        .is_some_and(|n| ranges.iter().any(|&(a, b)| n >= a && n <= b))
                })
            });
            let intent_ok = intents.as_ref().is_none_or(|patterns| {
                partition_or_scan_matches_intent(
                    catalogue,
                    entry.scans.as_slice(),
                    &entry.intents,
                    patterns,
                )
            });
            obs_ok && field_ok && scan_ok && intent_ok
        });
        if channels_by_partition.is_empty() {
            return Err(empty_selection());
        }

        let time_bounds = resolve_time_bounds(
            observation,
            channels_by_partition.keys().copied(),
            selection.timerange.as_deref(),
        )?;

        let partition_lambda_m = channels_by_partition
            .keys()
            .filter_map(|&pid| {
                let entry = catalogue.partition(pid);
                let ref_hz = catalogue
                    .windows
                    .get(entry.window.0 as usize)
                    .and_then(|w| w.reference_frequency.as_ref().map(|f| f.hz()))
                    .filter(|hz| hz.is_finite() && *hz > 0.0)
                    .or_else(|| {
                        entry
                            .frequencies_hz
                            .first()
                            .copied()
                            .filter(|hz| hz.is_finite() && *hz > 0.0)
                    })?;
                Some((pid, 299_792_458.0 / ref_hz))
            })
            .collect();

        Ok(Self {
            fields,
            scan_ranges,
            observations,
            intents,
            channels_by_partition,
            baselines_by_partition,
            correlations_by_partition,
            uv_intervals,
            partition_lambda_m,
            time_bounds,
        })
    }

    /// Whether a scan at `scan_id` passes the `scan_ranges` filter.
    #[must_use]
    pub fn scan_selected(&self, catalogue: &Catalogue, scan_id: ScanId) -> bool {
        let scan = &catalogue.scans[scan_id.0 as usize];
        if let Some(ranges) = &self.scan_ranges
            && !scan
                .number
                .is_some_and(|n| ranges.iter().any(|&(a, b)| n >= a && n <= b))
        {
            return false;
        }
        true
    }

    /// Whether `(scan_id, partition_id)` passes the `intent` filter.
    #[must_use]
    pub fn scan_intent_selected(
        &self,
        catalogue: &Catalogue,
        partition: PartitionId,
        scan_id: ScanId,
    ) -> bool {
        let Some(patterns) = &self.intents else {
            return true;
        };
        let scan_intents = &catalogue.scans[scan_id.0 as usize].intents;
        let part_intents = &catalogue.partition(partition).intents;
        scan_intents
            .iter()
            .chain(part_intents.iter())
            .any(|label| patterns.iter().any(|p| p.matches(label)))
    }

    /// Whether `field_id` passes `fields`.
    #[must_use]
    pub fn field_selected(&self, field_id: FieldId) -> bool {
        self.fields
            .as_ref()
            .is_none_or(|ids| ids.contains(&field_id))
    }

    /// Whether UTC/scale time at `(time_scale, time_origin, offset_s)` passes `time_bounds`.
    #[must_use]
    pub fn time_selected(&self, mjd_seconds: f64) -> bool {
        self.time_bounds
            .as_ref()
            .is_none_or(|bounds| bounds.iter().any(|b| b.contains(mjd_seconds)))
    }

    /// Whether `(u, v)` in metres at `partition` passes `uv_intervals`.
    #[must_use]
    pub fn uv_selected(&self, partition: PartitionId, u_m: f64, v_m: f64) -> bool {
        let Some(intervals) = &self.uv_intervals else {
            return true;
        };
        let dist_m = u_m.hypot(v_m);
        let lambda_m = self.partition_lambda_m.get(&partition).copied();
        intervals.iter().any(|iv| {
            let value = if iv.wavelengths {
                let Some(lambda) = lambda_m.filter(|l| l.is_finite() && *l > 0.0) else {
                    return false;
                };
                dist_m / lambda
            } else {
                dist_m
            };
            interval_contains(iv, value)
        })
    }

    /// Whether at least one baseline of `partition` has index `baseline_idx`.
    #[must_use]
    pub fn baseline_indices(&self, partition: PartitionId) -> &[usize] {
        self.baselines_by_partition
            .get(&partition)
            .map_or(&[], Vec::as_slice)
    }

    /// Selected correlation indices (into `partition.correlations`) for `partition`, or `None` for all.
    #[must_use]
    pub fn correlation_indices(&self, partition: PartitionId) -> Option<&[usize]> {
        self.correlations_by_partition
            .as_ref()
            .and_then(|map| map.get(&partition))
            .map(Vec::as_slice)
    }
}

fn interval_contains(iv: &UvDistanceInterval, value: f64) -> bool {
    if !value.is_finite() {
        return false;
    }
    let lower_ok = match iv.lower {
        Some(limit) if limit.inclusive => value >= limit.value,
        Some(limit) => value > limit.value,
        None => true,
    };
    let upper_ok = match iv.upper {
        Some(limit) if limit.inclusive => value <= limit.value,
        Some(limit) => value < limit.value,
        None => true,
    };
    lower_ok && upper_ok
}

fn empty_selection() -> ObservationError {
    request_error("MSSelectionNullSelection : The selected table has zero rows.")
}

fn resolve_fields(
    catalogue: &Catalogue,
    selector: Option<&str>,
) -> Result<Option<BTreeSet<FieldId>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(None);
    };
    let rows: Vec<FieldSelectorRow<'_>> = catalogue
        .fields
        .iter()
        .map(|f| FieldSelectorRow {
            name: f.name.as_str(),
            code: None,
            flagged: false,
        })
        .collect();
    if let Ok(ids) = resolve_field_selector_rows(&rows, raw) {
        if ids.is_empty() {
            return Err(empty_selection());
        }
        return Ok(Some(ids.into_iter().map(|id| FieldId(id as u32)).collect()));
    }
    // Retry with XRADIO `_N` suffix stripped from field names for plain name selectors.
    let alias_names: Vec<String> = catalogue
        .fields
        .iter()
        .map(|f| strip_xradio_suffix(&f.name).to_string())
        .collect();
    let alias_rows: Vec<FieldSelectorRow<'_>> = alias_names
        .iter()
        .map(|name| FieldSelectorRow {
            name: name.as_str(),
            code: None,
            flagged: false,
        })
        .collect();
    let ids =
        resolve_field_selector_rows(&alias_rows, raw).map_err(|e| request_error(e.to_string()))?;
    if ids.is_empty() {
        return Err(empty_selection());
    }
    Ok(Some(ids.into_iter().map(|id| FieldId(id as u32)).collect()))
}

fn strip_xradio_suffix(name: &str) -> &str {
    let Some((prefix, suffix)) = name.rsplit_once('_') else {
        return name;
    };
    if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) {
        prefix
    } else {
        name
    }
}

fn resolve_scan_ranges(
    selector: Option<&str>,
) -> Result<Option<Vec<(i32, i32)>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(None);
    };
    let prefix = flagdata_lexer_prefix(raw);
    if prefix.trim().is_empty() {
        return Err(invalid_scan(raw));
    }
    let ranges = parse_numeric_row_id_ranges(prefix, "scan").map_err(|_| invalid_scan(raw))?;
    Ok(Some(ranges))
}

fn invalid_scan(raw: &str) -> ObservationError {
    request_error(format!("invalid scan selector {raw:?}"))
}

fn resolve_observations(
    catalogue: &Catalogue,
    selector: Option<&str>,
) -> Result<Option<BTreeSet<ObservationId>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(None);
    };
    let ids =
        parse_numeric_id_selector(raw, "observation").map_err(|e| request_error(e.to_string()))?;
    let max = catalogue.observations.len() as i32;
    let selected: BTreeSet<ObservationId> = ids
        .into_iter()
        .filter(|&id| id >= 0 && id < max)
        .map(|id| ObservationId(id as u32))
        .collect();
    if selected.is_empty() {
        return Err(empty_selection());
    }
    Ok(Some(selected))
}

fn resolve_spw_channels(
    catalogue: &Catalogue,
    spw: &str,
) -> Result<BTreeMap<PartitionId, Vec<usize>>, ObservationError> {
    let trimmed = spw.trim();
    if trimmed.is_empty() || trimmed == "*" {
        return Ok(catalogue
            .partition_ids()
            .into_iter()
            .map(|id| {
                let nchan = catalogue.partition(id).frequencies_hz.len();
                (id, (0..nchan).collect())
            })
            .collect());
    }
    if trimmed.starts_with(',') || trimmed.ends_with(',') || trimmed.contains(",,") {
        return Err(request_error(format!("invalid spw selector {trimmed:?}")));
    }
    for term in trimmed.split(',') {
        let spw_part = term.split(':').next().unwrap_or("").trim();
        if let Some((a, b)) = spw_part.split_once('~')
            && let (Ok(lo), Ok(hi)) = (a.trim().parse::<i32>(), b.trim().parse::<i32>())
            && lo > hi
        {
            return Err(request_error(format!(
                "invalid spw selector {trimmed:?}: reversed range"
            )));
        }
    }
    let selectors = parse_spw_selector(trimmed).map_err(|e| {
        request_error(format!(
            "invalid spectral-window selection {trimmed:?}: {e}"
        ))
    })?;
    let max_window = catalogue.windows.len() as i32;
    let mut per_window: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for sel in &selectors {
        if sel.spw_id < 0 || sel.spw_id >= max_window {
            return Err(request_error(format!(
                "invalid spectral-window selection {trimmed:?}: No Spw ID(s) matched {}",
                sel.spw_id
            )));
        }
        let wid = sel.spw_id as usize;
        let sample_nchan = catalogue
            .partitions
            .iter()
            .find(|p| p.window.0 as usize == wid)
            .map(|p| p.frequencies_hz.len())
            .unwrap_or(0);
        if sample_nchan == 0 {
            continue;
        }
        let set = per_window.entry(wid).or_default();
        match &sel.channels {
            Some(chans) => {
                let idxs = chans.indices(sample_nchan).map_err(|e| {
                    request_error(format!(
                        "invalid spectral-window selection {trimmed:?}: {e}"
                    ))
                })?;
                set.extend(idxs);
            }
            None => set.extend(0..sample_nchan),
        }
    }
    let mut out = BTreeMap::new();
    for id in catalogue.partition_ids() {
        let wid = catalogue.partition(id).window.0 as usize;
        if let Some(chans) = per_window.get(&wid)
            && !chans.is_empty()
        {
            out.insert(id, chans.iter().copied().collect());
        }
    }
    Ok(out)
}

fn partition_or_scan_matches_intent(
    catalogue: &Catalogue,
    scans: &[ScanId],
    part_intents: &[String],
    patterns: &[IntentSelector],
) -> bool {
    part_intents
        .iter()
        .any(|l| patterns.iter().any(|p| p.matches(l)))
        || scans.iter().any(|s| {
            catalogue.scans[s.0 as usize]
                .intents
                .iter()
                .any(|l| patterns.iter().any(|p| p.matches(l)))
        })
}

fn resolve_baselines(
    catalogue: &Catalogue,
    partitions: &[PartitionId],
    selector: Option<&str>,
) -> Result<BTreeMap<PartitionId, Vec<usize>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(partitions
            .iter()
            .map(|&pid| (pid, (0..catalogue.partition(pid).baselines.len()).collect()))
            .collect());
    };
    let terms = parse_antenna_terms(catalogue, raw)?;
    let mut out = BTreeMap::new();
    for &pid in partitions {
        let baselines = &catalogue.partition(pid).baselines;
        let only_negations = terms.iter().all(|t| t.negated);
        let indices: Vec<usize> = baselines
            .iter()
            .enumerate()
            .filter_map(|(idx, &bl)| {
                let matched = baseline_matches(bl, &terms, only_negations);
                matched.then_some(idx)
            })
            .collect();
        if !indices.is_empty() {
            out.insert(pid, indices);
        }
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BaselineMode {
    AnyIncluding,
    CrossOnly,
    CrossAndAuto,
    AutoOnly,
}

struct AntennaTerm {
    negated: bool,
    mode: BaselineMode,
    left: BTreeSet<AntennaId>,
    right: BTreeSet<AntennaId>,
}

fn parse_antenna_terms(
    catalogue: &Catalogue,
    raw: &str,
) -> Result<Vec<AntennaTerm>, ObservationError> {
    let mut terms = Vec::new();
    for raw_part in raw.split(';').flat_map(|s| s.split(',')).map(str::trim) {
        if raw_part.is_empty() {
            continue;
        }
        let (negated, body) = match raw_part.strip_prefix('!') {
            Some(rest) => (true, rest.trim()),
            None => (false, raw_part),
        };
        let term = if let Some(left) = body.strip_suffix("&&&") {
            let set = resolve_antenna_set(catalogue, left.trim())?;
            AntennaTerm {
                negated,
                mode: BaselineMode::AutoOnly,
                right: set.clone(),
                left: set,
            }
        } else if let Some((l, r)) = body.split_once("&&") {
            let left = resolve_antenna_set(catalogue, l.trim())?;
            let right = if r.trim().is_empty() || r.trim() == "*" {
                (0..catalogue.antennas.len())
                    .map(|i| AntennaId(i as u32))
                    .collect()
            } else {
                resolve_antenna_set(catalogue, r.trim())?
            };
            AntennaTerm {
                negated,
                mode: BaselineMode::CrossAndAuto,
                left,
                right,
            }
        } else if let Some((l, r)) = body.split_once('&') {
            let left = resolve_antenna_set(catalogue, l.trim())?;
            let right = if r.trim().is_empty() || r.trim() == "*" {
                (0..catalogue.antennas.len())
                    .map(|i| AntennaId(i as u32))
                    .collect()
            } else {
                resolve_antenna_set(catalogue, r.trim())?
            };
            AntennaTerm {
                negated,
                mode: BaselineMode::CrossOnly,
                left,
                right,
            }
        } else {
            let left = resolve_antenna_set(catalogue, body)?;
            AntennaTerm {
                negated,
                mode: BaselineMode::AnyIncluding,
                left,
                right: BTreeSet::new(),
            }
        };
        terms.push(term);
    }
    if terms.is_empty() {
        return Err(request_error(format!("invalid antenna selector {raw:?}")));
    }
    Ok(terms)
}

fn resolve_antenna_set(
    catalogue: &Catalogue,
    expr: &str,
) -> Result<BTreeSet<AntennaId>, ObservationError> {
    let trimmed = expr.trim();
    if trimmed == "*" {
        return Ok((0..catalogue.antennas.len())
            .map(|i| AntennaId(i as u32))
            .collect());
    }
    if let Some((a, b)) = trimmed.split_once('~')
        && let (Ok(start), Ok(end)) = (a.trim().parse::<usize>(), b.trim().parse::<usize>())
        && start <= end
        && end < catalogue.antennas.len()
    {
        return Ok((start..=end).map(|i| AntennaId(i as u32)).collect());
    }
    if let Ok(id) = trimmed.parse::<usize>()
        && id < catalogue.antennas.len()
    {
        return Ok(BTreeSet::from([AntennaId(id as u32)]));
    }
    let matches: BTreeSet<AntennaId> = catalogue
        .antennas
        .iter()
        .enumerate()
        .filter_map(|(idx, ant)| {
            (wildcard_matches(trimmed, &ant.name)
                || wildcard_matches(trimmed, strip_station_suffix(&ant.name, &ant.station)))
            .then_some(AntennaId(idx as u32))
        })
        .collect();
    if matches.is_empty() {
        return Err(request_error(format!(
            "antenna selector {expr:?} matched no antennas"
        )));
    }
    Ok(matches)
}

fn strip_station_suffix<'a>(name: &'a str, station: &str) -> &'a str {
    if !station.is_empty()
        && let Some(prefix) = name.strip_suffix(station)
        && let Some(stripped) = prefix.strip_suffix('_')
    {
        return stripped;
    }
    name
}

fn wildcard_matches(pattern: &str, candidate: &str) -> bool {
    if !pattern.contains('*') && !pattern.contains('?') {
        return pattern.eq_ignore_ascii_case(candidate);
    }
    IntentSelector::Mode(pattern.to_string()).matches(candidate)
}

fn baseline_matches(bl: OrderedBaseline, terms: &[AntennaTerm], only_negations: bool) -> bool {
    let term_matches = |t: &AntennaTerm| match t.mode {
        BaselineMode::AnyIncluding => {
            t.left.contains(&bl.antenna1) || t.left.contains(&bl.antenna2)
        }
        BaselineMode::AutoOnly => bl.antenna1 == bl.antenna2 && t.left.contains(&bl.antenna1),
        BaselineMode::CrossOnly => {
            bl.antenna1 != bl.antenna2
                && ((t.left.contains(&bl.antenna1) && t.right.contains(&bl.antenna2))
                    || (t.right.contains(&bl.antenna1) && t.left.contains(&bl.antenna2)))
        }
        BaselineMode::CrossAndAuto => {
            (t.left.contains(&bl.antenna1) && t.right.contains(&bl.antenna2))
                || (t.right.contains(&bl.antenna1) && t.left.contains(&bl.antenna2))
        }
    };
    let mut included = only_negations;
    for term in terms {
        if term_matches(term) {
            included = !term.negated;
        }
    }
    included
}

fn resolve_correlations(
    catalogue: &Catalogue,
    partitions: &[PartitionId],
    selector: Option<&str>,
) -> Result<Option<BTreeMap<PartitionId, Vec<usize>>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(None);
    };
    fn strip_op(token: &str) -> &str {
        [
            "ABS_", "ARG_", "REAL_", "IMAG_", "NORM_", "ABS ", "ARG ", "REAL ", "IMAG ", "NORM ",
        ]
        .into_iter()
        .find_map(|prefix| token.strip_prefix(prefix))
        .unwrap_or(token)
        .trim()
    }
    let tokens: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| strip_op(&s.to_ascii_uppercase()).to_string())
        .collect();
    if tokens.iter().any(|t| t == "ALL") {
        return Ok(None);
    }
    let requested: Vec<Correlation> = tokens
        .iter()
        .map(|label| {
            Correlation::ALL
                .iter()
                .find(|c| c.label().eq_ignore_ascii_case(label))
                .copied()
                .ok_or_else(|| request_error(format!("unknown correlation product {label:?}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = BTreeMap::new();
    for &pid in partitions {
        let stored = &catalogue.partition(pid).correlations;
        let mut indices: Vec<usize> = stored
            .iter()
            .enumerate()
            .filter_map(|(i, c)| requested.contains(c).then_some(i))
            .collect();
        indices.sort_unstable();
        if !indices.is_empty() {
            out.insert(pid, indices);
        }
    }
    if out.is_empty() {
        return Err(request_error(format!(
            "correlation selector {raw:?} matched no selected partition products"
        )));
    }
    Ok(Some(out))
}

fn resolve_time_bounds(
    observation: &dyn Observation,
    partitions: impl Iterator<Item = PartitionId>,
    selector: Option<&str>,
) -> Result<Option<Vec<TimeBound>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(None);
    };
    if let Some(bounds) = parse_numeric_time_bounds(raw) {
        return Ok(Some(bounds?));
    }
    let catalogue = observation.catalogue();
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let mut earliest: Option<(f64, f64)> = None;
    for pid in partitions {
        let Some(group) = catalogue.partition(pid).data_groups.first() else {
            continue;
        };
        let grid = observation.grid(pid, &group.name)?;
        if let Some(&first_s) = grid.times_s.first() {
            let mjd_s = EpochView::new(
                grid.time_scale,
                grid.time_origin,
                ArrayView1::from(&[first_s]),
            )
            .seconds_since(0, mjd0);
            if earliest.is_none_or(|(best, _)| mjd_s < best) {
                earliest = Some((mjd_s, grid.interval_s.max(0.1)));
            }
        }
    }
    let (first_mjd_s, exposure) = earliest.ok_or_else(empty_selection)?;
    let bounds = parse_time_bounds(raw, first_mjd_s, exposure)
        .map_err(|e| request_error(format!("timerange: {e}")))?;
    Ok(Some(bounds))
}

fn parse_numeric_time_bounds(raw: &str) -> Option<Result<Vec<TimeBound>, ObservationError>> {
    raw.split(',')
        .map(|part| {
            let (start_str, end_str) = part.trim().split_once('~')?;
            let start = start_str.trim().parse::<f64>().ok()?;
            let end = end_str.trim().parse::<f64>().ok()?;
            (start.is_finite()
                && end.is_finite()
                && (start > f64::from(i32::MAX) || end > f64::from(i32::MAX)))
            .then_some((start, end))
        })
        .collect::<Option<Vec<_>>>()
        .map(|ranges| {
            ranges
                .into_iter()
                .map(|(start, end)| {
                    if start > end {
                        return Err(request_error(format!(
                            "timerange: start {start} exceeds end {end}"
                        )));
                    }
                    Ok(TimeBound::Range(start, end))
                })
                .collect()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_mjd_timeranges_handle_commas_and_reject_inverted_bounds() {
        let ok = parse_numeric_time_bounds("4.89e9~4.90e9, 4.91e9~4.92e9")
            .expect("recognized as MJD ranges")
            .expect("valid ranges");
        assert_eq!(ok.len(), 2);
        let err = parse_numeric_time_bounds("4.90e9~4.89e9")
            .expect("recognized as MJD range")
            .expect_err("inverted MJD range must fail");
        assert!(err.to_string().contains("exceeds end"));
    }
}
