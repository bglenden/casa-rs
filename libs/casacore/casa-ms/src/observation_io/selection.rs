// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared store-agnostic CASA selection resolution against an [`Observation`]'s
//! [`Catalogue`] and partition grids, reused by both flagging and transform
//! consumers (#1055).

use std::collections::{BTreeMap, BTreeSet};

use casa_core::Correlation;
use casa_core::measures::{EpochView, MjdHighPrec};
use casa_observation::{
    Catalogue, FieldId, Observation, ObservationError, ObservationId, PartitionId, ScanId,
};
use ndarray::ArrayView1;

use super::update::request_error;
use crate::selection::antenna_expr::{AntennaRow, resolve_antenna_selector};
use crate::selection::parser::{
    FieldSelectorRow, TimeBound, parse_time_bounds, resolve_field_selector_rows,
};
use crate::selection::syntax::{
    IntentSelector, catalogue_ids, parse_intent_selector, parse_numeric_row_id_ranges,
    parse_spw_ranges,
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
    /// Intent selection is complete here. Field, scan and time may still
    /// vary between integrations within a partition.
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
        let intents = resolve_intents(selection.intent.as_deref())?;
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

        let mut baselines_by_partition = resolve_baselines(
            catalogue,
            &channels_by_partition.keys().copied().collect::<Vec<_>>(),
            selection.antenna.as_deref(),
        )?;
        channels_by_partition.retain(|pid, _| baselines_by_partition.contains_key(pid));
        if channels_by_partition.is_empty() {
            return Err(empty_selection());
        }

        let mut correlations_by_partition = resolve_correlations(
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
            let intent_ok = intents
                .as_ref()
                .is_none_or(|patterns| partition_matches_intent(catalogue, pid, patterns));
            obs_ok && field_ok && scan_ok && intent_ok
        });
        if channels_by_partition.is_empty() {
            return Err(empty_selection());
        }
        baselines_by_partition.retain(|pid, _| channels_by_partition.contains_key(pid));
        if let Some(corrs) = &mut correlations_by_partition {
            corrs.retain(|pid, _| channels_by_partition.contains_key(pid));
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

    /// Whether the samples of this partition pass the intent filter.
    /// All scans in a partition share its intents. The catalogue scan
    /// also lists intents of other partitions with the same scan name.
    #[must_use]
    pub fn scan_intent_selected(
        &self,
        catalogue: &Catalogue,
        partition: PartitionId,
        _scan_id: ScanId,
    ) -> bool {
        self.intents
            .as_ref()
            .is_none_or(|patterns| partition_matches_intent(catalogue, partition, patterns))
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

fn resolve_intents(
    selector: Option<&str>,
) -> Result<Option<Vec<IntentSelector>>, ObservationError> {
    let Some(raw) = selector
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "*")
    else {
        return Ok(None);
    };
    let patterns = parse_intent_selector(raw);
    if patterns.is_empty() {
        return Err(request_error(format!("invalid intent selector {raw:?}")));
    }
    Ok(Some(patterns))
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
            code: f.code.as_deref(),
            flagged: f.flagged.unwrap_or(false),
        })
        .collect();
    let ids = match resolve_field_selector_rows(&rows, raw) {
        Ok(ids) => ids,
        Err(primary_err) => {
            // Retry with XRADIO `_N` suffix stripped from field names for plain name selectors.
            let alias_rows: Vec<FieldSelectorRow<'_>> = catalogue
                .fields
                .iter()
                .map(|f| FieldSelectorRow {
                    name: strip_xradio_suffix(&f.name),
                    code: f.code.as_deref(),
                    flagged: f.flagged.unwrap_or(false),
                })
                .collect();
            let any_changed = rows
                .iter()
                .zip(&alias_rows)
                .any(|(orig, alias)| orig.name != alias.name);
            if any_changed {
                resolve_field_selector_rows(&alias_rows, raw)
                    .map_err(|e| request_error(e.to_string()))?
            } else {
                return Err(request_error(primary_err.to_string()));
            }
        }
    };
    if ids.is_empty() {
        return Err(empty_selection());
    }
    let resolved = ids
        .into_iter()
        .map(|id| {
            u32::try_from(id)
                .map(FieldId)
                .map_err(|_| request_error(format!("invalid negative field id {id}")))
        })
        .collect::<Result<BTreeSet<_>, _>>()?;
    Ok(Some(resolved))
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
    let selected: BTreeSet<_> = catalogue_ids(raw, "observation", catalogue.observations.len())
        .map_err(|e| request_error(e.to_string()))?
        .map(ObservationId)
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
            .filter_map(|id| {
                let nchan = catalogue.partition(id).frequencies_hz.len();
                (nchan > 0).then(|| (id, (0..nchan).collect()))
            })
            .collect());
    }
    if trimmed.split(',').any(|term| term.trim().is_empty()) {
        return Err(request_error(format!("invalid spw selector {trimmed:?}")));
    }
    let mut expanded_terms = Vec::new();
    for term in trimmed.split(',') {
        let term = term.trim();
        let (spw_part, chan_part) = match term.split_once(':') {
            Some((spw, chans)) => (spw.trim(), Some(chans.trim())),
            None => (term, None),
        };
        if spw_part == "*" {
            let Some(last) = catalogue.windows.len().checked_sub(1) else {
                return Ok(BTreeMap::new());
            };
            let range = if last == 0 {
                "0".to_owned()
            } else {
                format!("0~{last}")
            };
            match chan_part {
                Some(chans) if !chans.is_empty() => expanded_terms.push(format!("{range}:{chans}")),
                _ => expanded_terms.push(range),
            }
            continue;
        }
        if let Some((a, b)) = spw_part.split_once('~')
            && let (Ok(lo), Ok(hi)) = (a.trim().parse::<i32>(), b.trim().parse::<i32>())
            && lo > hi
        {
            return Err(request_error(format!(
                "invalid spw selector {trimmed:?}: reversed range"
            )));
        }
        expanded_terms.push(term.to_owned());
    }
    let normalized = expanded_terms.join(",");
    let selectors = parse_spw_ranges(&normalized).map_err(|e| {
        request_error(format!(
            "invalid spectral-window selection {trimmed:?}: {e}"
        ))
    })?;
    let mut per_window: BTreeMap<usize, BTreeSet<usize>> = BTreeMap::new();
    for sel in selectors {
        if let Some(id) = sel.first_invalid_window(catalogue.windows.len()) {
            return Err(request_error(format!(
                "invalid spectral-window selection {trimmed:?}: No Spw ID(s) matched {id}"
            )));
        }
        for id in sel.windows {
            let wid = id as usize;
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

fn partition_matches_intent(
    catalogue: &Catalogue,
    partition: PartitionId,
    patterns: &[IntentSelector],
) -> bool {
    let entry = catalogue.partition(partition);
    if !entry.states.is_empty() {
        return entry.states.iter().any(|state_id| {
            let Some(state) = catalogue.states.get(state_id.0 as usize) else {
                return false;
            };
            if state.flagged == Some(true) {
                return false;
            }
            let state_num = i32::try_from(state_id.0).ok();
            patterns.iter().any(|pattern| match pattern {
                IntentSelector::State(id) => state_num == Some(*id),
                IntentSelector::StateRange(lo, hi) => {
                    state_num.is_some_and(|n| n >= *lo && n <= *hi)
                }
                IntentSelector::Mode(_) => {
                    pattern.matches(&state.obs_mode)
                        || state
                            .obs_mode
                            .split(',')
                            .map(str::trim)
                            .filter(|part| !part.is_empty())
                            .any(|part| pattern.matches(part))
                }
            })
        });
    }
    entry
        .intents
        .iter()
        .any(|label| patterns.iter().any(|pattern| pattern.matches(label)))
}

fn resolve_baselines(
    catalogue: &Catalogue,
    partitions: &[PartitionId],
    selector: Option<&str>,
) -> Result<BTreeMap<PartitionId, Vec<usize>>, ObservationError> {
    let Some(raw) = selector.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(partitions
            .iter()
            .map(|&pid| (pid, (0..catalogue.partition(pid).baselines.len()).collect()))
            .collect());
    };
    let exact_rows: Vec<AntennaRow<'_>> = catalogue
        .antennas
        .iter()
        .map(|ant| AntennaRow {
            name: ant.name.as_str(),
            station: ant.station.as_str(),
            position_m: ant.position.as_itrf(),
        })
        .collect();
    let baseline = match resolve_antenna_selector(&exact_rows, raw) {
        Ok(selection) => selection,
        Err(primary_err) => {
            let stripped_rows: Vec<AntennaRow<'_>> = catalogue
                .antennas
                .iter()
                .map(|ant| AntennaRow {
                    name: strip_station_suffix(&ant.name, &ant.station),
                    station: ant.station.as_str(),
                    position_m: ant.position.as_itrf(),
                })
                .collect();
            let any_changed = exact_rows
                .iter()
                .zip(&stripped_rows)
                .any(|(orig, stripped)| orig.name != stripped.name);
            if any_changed {
                resolve_antenna_selector(&stripped_rows, raw)
                    .map_err(|e| request_error(e.to_string()))?
            } else {
                return Err(request_error(primary_err.to_string()));
            }
        }
    };
    let mut out = BTreeMap::new();
    for &pid in partitions {
        let baselines = &catalogue.partition(pid).baselines;
        let indices: Vec<usize> = baselines
            .iter()
            .enumerate()
            .filter_map(|(idx, &bl)| {
                baseline
                    .holds(bl.antenna1.0 as usize, bl.antenna2.0 as usize)
                    .then_some(idx)
            })
            .collect();
        if !indices.is_empty() {
            out.insert(pid, indices);
        }
    }
    Ok(out)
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
    if tokens.is_empty() {
        return Err(request_error(format!(
            "invalid correlation selector {raw:?}"
        )));
    }
    let mut select_all = false;
    let mut requested = Vec::with_capacity(tokens.len());
    for label in &tokens {
        if label == "ALL" || label == "*" {
            select_all = true;
            continue;
        }
        let corr = Correlation::ALL
            .iter()
            .find(|c| c.label().eq_ignore_ascii_case(label))
            .copied()
            .ok_or_else(|| request_error(format!("unknown correlation product {label:?}")))?;
        requested.push(corr);
    }
    if select_all {
        return Ok(None);
    }
    let mut out = BTreeMap::new();
    for &pid in partitions {
        let stored = &catalogue.partition(pid).correlations;
        let indices: Vec<usize> = stored
            .iter()
            .enumerate()
            .filter_map(|(i, c)| requested.contains(c).then_some(i))
            .collect();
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
        let Some((_, group)) = catalogue.partition(pid).initialization_group() else {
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
            if !mjd_s.is_finite() {
                return Err(ObservationError::InvalidStore {
                    reason: format!("partition {pid:?} contains a non-finite grid timestamp"),
                });
            }
            let exposure = if grid.interval_s.is_finite() && grid.interval_s > 0.0 {
                grid.interval_s.max(0.1)
            } else {
                0.1
            };
            if earliest.is_none_or(|(best, _)| mjd_s < best) {
                earliest = Some((mjd_s, exposure));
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
    use std::sync::Arc;

    use casa_core::measures::EpochRef;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::measures::position::MPosition;
    use casa_core::quanta::Quantity;
    use casa_observation::{
        AccessRequest, AntennaEntry, AntennaId, DataGroupEntry, Estimate, FieldEntry,
        FieldSelection, GroupKey, Grouping, OrderedBaseline, PartitionEntry, PointingRequest,
        PointingSeries, ScanEntry, StateEntry, StateId, TimeBaselineGrid, Traversal, UvwFrame,
        VisibilityUnits, WindowEntry, WindowId,
    };

    use super::*;

    struct StubObservation {
        catalogue: Arc<Catalogue>,
        grids: Vec<TimeBaselineGrid>,
    }

    impl Observation for StubObservation {
        fn catalogue(&self) -> &Arc<Catalogue> {
            &self.catalogue
        }

        fn grid(
            &self,
            partition: PartitionId,
            _data_group: &str,
        ) -> Result<TimeBaselineGrid, ObservationError> {
            Ok(self.grids[partition.0 as usize].clone())
        }

        fn estimate(&self, _request: &AccessRequest) -> Result<Estimate, ObservationError> {
            unimplemented!()
        }

        fn bind_read(&self, _request: &AccessRequest) -> Result<Traversal<'_>, ObservationError> {
            unimplemented!()
        }

        fn group_keys(
            &self,
            _partition: PartitionId,
            _data_group: &str,
            _grouping: Grouping,
            _fields: &FieldSelection,
        ) -> Result<Option<Vec<Option<GroupKey>>>, ObservationError> {
            unimplemented!()
        }

        fn pointing(&self, _request: &PointingRequest) -> Result<PointingSeries, ObservationError> {
            unimplemented!()
        }

        fn pointing_bytes(&self) -> Result<usize, ObservationError> {
            Ok(0)
        }
    }

    fn stub_observation() -> StubObservation {
        let antenna = |name: &str, station: &str, x: f64| AntennaEntry {
            name: name.to_owned(),
            station: station.to_owned(),
            position: MPosition::new_itrf(x, 0.0, 0.0),
            mount: "ALT-AZ".to_owned(),
            dish_diameter: Quantity::new(12.0, "m").unwrap(),
            flagged: Some(false),
        };
        let field = |name: &str, code: Option<&str>, flagged: bool| FieldEntry {
            name: name.to_owned(),
            phase_centre: MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
            reference_epoch: None,
            source_name: None,
            source: None,
            code: code.map(str::to_owned),
            delay_centre: None,
            reference_centre: None,
            flagged: Some(flagged),
            ephemeris: None,
        };
        let group = DataGroupEntry {
            name: "base".to_owned(),
            visibilities: "VISIBILITY".to_owned(),
            flags: "FLAG".to_owned(),
            weights: "WEIGHT".to_owned(),
            uvw: "UVW".to_owned(),
            units: VisibilityUnits::Undeclared,
            uvw_frame: UvwFrame {
                effective: DirectionRef::J2000,
                stored_label: Some(DirectionRef::J2000),
            },
        };
        let baselines = vec![
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(0),
            },
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(1),
            },
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(2),
            },
            OrderedBaseline {
                antenna1: AntennaId(1),
                antenna2: AntennaId(2),
            },
            OrderedBaseline {
                antenna1: AntennaId(1),
                antenna2: AntennaId(1),
            },
        ];
        let partition =
            |win: u32, obs: u32, field_id: u32, state_id: u32, intent: &str| PartitionEntry {
                spectral_window: format!("spw_{win}"),
                window: WindowId(win),
                frequencies_hz: vec![1.0e9, 1.1e9, 1.2e9, 1.3e9],
                frequency_frame: FrequencyRef::TOPO,
                channel_widths_hz: vec![1.0e8; 4],
                correlations: vec![Correlation::XX, Correlation::YY],
                intents: vec![intent.to_owned()],
                observation: ObservationId(obs),
                feeds: None,
                fields: vec![FieldId(field_id)],
                scans: vec![ScanId(0)],
                baselines: baselines.clone(),
                time_scale: EpochRef::UTC,
                time_origin: MjdHighPrec::new(60_000.0, 0.0),
                data_groups: vec![group.clone()],
                receptors: BTreeMap::new(),
                states: vec![StateId(state_id)],
                processor: None,
            };
        let catalogue = Catalogue {
            antennas: vec![
                antenna("DV01_A01", "A01", 0.0),
                antenna("DV02_A02", "A02", 50.0),
                antenna("DV03_A03", "A03", 200.0),
            ],
            fields: vec![
                field("CAL_0", Some("CALIBRATE"), false),
                field("SRC_1", Some("TARGET"), false),
                field("FLAGGED_2", Some("BAD"), true),
            ],
            scans: vec![ScanEntry {
                name: "1".to_owned(),
                number: Some(1),
                intents: vec!["OBSERVE_TARGET".to_owned()],
            }],
            observations: vec![Default::default(), Default::default()],
            partitions: vec![
                partition(0, 0, 0, 0, "CALIBRATE_BANDPASS"),
                partition(1, 1, 1, 1, "OBSERVE_TARGET"),
                partition(1, 1, 1, 2, "FLAGGED_INTENT"),
            ],
            windows: vec![
                WindowEntry {
                    name: "spw0".to_owned(),
                    ..WindowEntry::default()
                },
                WindowEntry {
                    name: "spw1".to_owned(),
                    ..WindowEntry::default()
                },
            ],
            states: vec![
                StateEntry {
                    obs_mode: "CALIBRATE_BANDPASS".to_owned(),
                    cal_k: None,
                    load_k: None,
                    signal: None,
                    reference: None,
                    sub_scan: None,
                    flagged: Some(false),
                },
                StateEntry {
                    obs_mode: "OBSERVE_TARGET".to_owned(),
                    cal_k: None,
                    load_k: None,
                    signal: None,
                    reference: None,
                    sub_scan: None,
                    flagged: Some(false),
                },
                StateEntry {
                    obs_mode: "FLAGGED_INTENT".to_owned(),
                    cal_k: None,
                    load_k: None,
                    signal: None,
                    reference: None,
                    sub_scan: None,
                    flagged: Some(true),
                },
            ],
            ..Catalogue::default()
        };
        let grid = TimeBaselineGrid {
            baselines,
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(60_000.0, 0.0),
            times_s: vec![10.0, 20.0],
            interval_s: 10.0,
            field_per_time: vec![FieldId(0), FieldId(0)],
            scan_per_time: vec![ScanId(0), ScanId(0)],
        };
        StubObservation {
            catalogue: Arc::new(catalogue),
            grids: vec![grid.clone(), grid.clone(), grid],
        }
    }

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

    #[test]
    fn antenna_selection_follows_casa_grammar_and_xradio_station_suffix() {
        let obs = stub_observation();
        // `0,1&2` selects cross baselines {0,1} x {2} -> indices 2 (0-2) and 3 (1-2).
        let sel = ObservationSelection::resolve(
            &obs,
            "",
            &MsSelection {
                antenna: Some("0,1&2".into()),
                ..MsSelection::default()
            },
        )
        .unwrap();
        assert_eq!(sel.baseline_indices(PartitionId(0)), &[2, 3]);

        // `0,1&` selects cross baselines WITHIN {0,1} -> only index 1 (0-1), NOT 0-2 or 1-2.
        let within = ObservationSelection::resolve(
            &obs,
            "",
            &MsSelection {
                antenna: Some("0,1&".into()),
                ..MsSelection::default()
            },
        )
        .unwrap();
        assert_eq!(within.baseline_indices(PartitionId(0)), &[1]);

        // `0,1&&&` selects autocorrelations of both 0 and 1 -> indices 0 (0-0) and 4 (1-1).
        let autos = ObservationSelection::resolve(
            &obs,
            "",
            &MsSelection {
                antenna: Some("0,1&&&".into()),
                ..MsSelection::default()
            },
        )
        .unwrap();
        assert_eq!(autos.baseline_indices(PartitionId(0)), &[0, 4]);

        // Bare antenna name with XRADIO station suffix stripped selects cross baselines only.
        let stripped = ObservationSelection::resolve(
            &obs,
            "",
            &MsSelection {
                antenna: Some("DV01".into()),
                ..MsSelection::default()
            },
        )
        .unwrap();
        assert_eq!(stripped.baseline_indices(PartitionId(0)), &[1, 2]);
    }

    #[test]
    fn field_intent_spw_correlation_and_partition_pruning_enforced() {
        let obs = stub_observation();

        // Field code selector works and flagged field is excluded by name.
        let by_code = ObservationSelection::resolve(
            &obs,
            "",
            &MsSelection {
                field: Some("CALIBRATE".into()),
                ..MsSelection::default()
            },
        )
        .unwrap();
        assert_eq!(
            by_code.fields.as_ref().unwrap(),
            &BTreeSet::from([FieldId(0)])
        );
        // Pruned partition 1 must also be removed from baselines_by_partition!
        assert!(by_code.baselines_by_partition.contains_key(&PartitionId(0)));
        assert!(!by_code.baselines_by_partition.contains_key(&PartitionId(1)));

        assert!(
            ObservationSelection::resolve(
                &obs,
                "",
                &MsSelection {
                    field: Some("FLAGGED_2".into()),
                    ..MsSelection::default()
                },
            )
            .is_err()
        );

        // Numeric state ID intent selects partition 1 and excludes flagged state 2.
        let by_state = ObservationSelection::resolve(
            &obs,
            "",
            &MsSelection {
                intent: Some("1".into()),
                ..MsSelection::default()
            },
        )
        .unwrap();
        assert_eq!(
            by_state
                .channels_by_partition
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            vec![PartitionId(1)]
        );
        assert!(
            ObservationSelection::resolve(
                &obs,
                "",
                &MsSelection {
                    intent: Some("2".into()),
                    ..MsSelection::default()
                },
            )
            .is_err()
        );
        assert!(
            ObservationSelection::resolve(
                &obs,
                "",
                &MsSelection {
                    intent: Some(" , , ".into()),
                    ..MsSelection::default()
                },
            )
            .is_err()
        );

        // SPW wildcard with channel restriction works; whitespace-only comma term fails.
        let star_chans =
            ObservationSelection::resolve(&obs, "*:1~2", &MsSelection::default()).expect("*:1~2");
        assert_eq!(
            star_chans.channels_by_partition[&PartitionId(0)],
            vec![1, 2]
        );
        assert_eq!(
            star_chans.channels_by_partition[&PartitionId(1)],
            vec![1, 2]
        );
        assert!(ObservationSelection::resolve(&obs, "0, ,1", &MsSelection::default()).is_err());

        // Correlation selector validates all tokens even when ALL is present.
        assert!(
            ObservationSelection::resolve(
                &obs,
                "",
                &MsSelection {
                    correlation: Some("ALL,BOGUS".into()),
                    ..MsSelection::default()
                },
            )
            .is_err()
        );
        assert!(
            ObservationSelection::resolve(
                &obs,
                "",
                &MsSelection {
                    correlation: Some(" , ".into()),
                    ..MsSelection::default()
                },
            )
            .is_err()
        );
    }
}
