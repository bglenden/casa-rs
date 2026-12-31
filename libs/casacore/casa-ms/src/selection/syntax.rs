// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reusable CASA-style selector parsing for MeasurementSet-facing APIs.
//!
//! CASA keeps generic selector parsing near `MSSelection`, while spectral cube
//! regridding and axis construction live lower in `SubMS` /
//! `MSTransformRegridder`. This module covers the former: reusable text
//! parsing for numeric-id selectors and SPW+channel selectors.

use crate::error::{MsError, MsResult};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, btree_map::Entry};

/// One `spw[:channel-selection]` clause from a CASA spectral-window selector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SpwSelector {
    /// Spectral-window id.
    pub spw_id: i32,
    /// Optional channel-selection clause following `:`.
    pub channels: Option<ChannelSelection>,
}

impl SpwSelector {
    /// Combine the channel restrictions for each selected window in expression
    /// order. A whole-window clause removes any restriction for that window.
    /// The caller selects rows separately using all the spectral-window IDs.
    pub fn channel_restrictions(clauses: Vec<Self>) -> BTreeMap<i32, ChannelSelection> {
        let mut restrictions = BTreeMap::<i32, ChannelSelection>::new();
        // A clause without channels dominates both earlier and later
        // restrictions, so skip those windows before collecting segments.
        let whole: std::collections::BTreeSet<_> = clauses
            .iter()
            .filter(|clause| clause.channels.is_none())
            .map(|clause| clause.spw_id)
            .collect();
        for Self { spw_id, channels } in clauses {
            let Some(channels) = channels.filter(|_| !whole.contains(&spw_id)) else {
                continue;
            };
            match restrictions.entry(spw_id) {
                Entry::Vacant(entry) => {
                    entry.insert(channels);
                }
                Entry::Occupied(mut entry) => {
                    entry.get_mut().segments.extend(channels.segments);
                }
            }
        }
        restrictions
    }
}

/// Parsed CASA channel selector such as `4~9;12~14` or `0~10^2`.
/// The last integer stride applies. Nonpositive strides default to one.
/// Positive strides
/// retain their full integer precision, even when wider than the span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChannelSelection {
    /// Ordered selector segments.
    pub segments: Vec<ChannelSelectionSegment>,
}

/// One contiguous channel-selection segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ChannelSelectionSegment {
    /// Inclusive starting channel.
    pub start: i32,
    /// Inclusive ending channel.
    pub end: i32,
    /// Positive stride between selected channels.
    pub stride: usize,
}

impl ChannelSelectionSegment {
    // Called only for previously expanded segments, whose endpoints and
    // stride have already been validated.
    fn contains_index(&self, index: usize) -> bool {
        let start = self.start as usize;
        let end = self.end as usize;
        (start.min(end)..=start.max(end)).contains(&index)
            && start.abs_diff(index).is_multiple_of(self.stride)
    }
}

impl ChannelSelection {
    /// Expand the selection into concrete channel indices for a spectral window
    /// with `total_channels` channels.
    ///
    /// # Errors
    /// Returns [`MsError::VersionError`] if any segment has a zero stride, a
    /// negative endpoint, or visits a channel at or past `total_channels`.
    pub fn indices(&self, total_channels: usize) -> MsResult<Vec<usize>> {
        self.expand_indices(total_channels, false)
    }

    /// Expand the ordered logical channel axis of a flagging agent. Overlaps
    /// contribute one logical channel for each segment that names the cell.
    ///
    /// # Errors
    /// Returns the same validation errors as [`ChannelSelection::indices`].
    pub fn indices_with_overlaps(&self, total_channels: usize) -> MsResult<Vec<usize>> {
        self.expand_indices(total_channels, true)
    }

    pub(super) fn validate_bounds(&self, total_channels: usize) -> MsResult<()> {
        for segment in &self.segments {
            if segment.stride == 0 {
                return Err(MsError::VersionError(
                    "channel selector stride must be positive".to_string(),
                ));
            }
            if segment.start < 0 || segment.end < 0 {
                return Err(MsError::VersionError(format!(
                    "channel selector segment {:?} uses a negative channel index",
                    segment
                )));
            }

            // The upper endpoint need not be reached by a stepped range.
            let start = segment.start as usize;
            let span = (segment.end as usize).saturating_sub(start);
            let highest = start + (span - span % segment.stride);
            if highest >= total_channels {
                return Err(MsError::VersionError(format!(
                    "channel selector segment {:?} exceeds spectral window with {total_channels} channels",
                    segment
                )));
            }
        }
        Ok(())
    }

    fn expand_indices(&self, total_channels: usize, retain_overlaps: bool) -> MsResult<Vec<usize>> {
        self.validate_bounds(total_channels)?;
        let mut indices = Vec::<usize>::new();
        let mut seen = (!retain_overlaps && self.segments.len() > 8)
            .then(std::collections::HashSet::<usize>::new);
        for (prior, segment) in self.segments.iter().enumerate() {
            // Walk offsets inside the interval so that neither a large stride
            // nor the step past the final channel can overflow an i32.
            let start = segment.start as usize;
            let end = segment.end as usize;
            for offset in (0..=start.abs_diff(end)).step_by(segment.stride) {
                let index = if start <= end {
                    start + offset
                } else {
                    start - offset
                };
                // A positive stride never repeats within this segment.
                let emit = if retain_overlaps {
                    true
                } else if let Some(seen) = seen.as_mut() {
                    seen.insert(index)
                } else {
                    !self.segments[..prior]
                        .iter()
                        .any(|s| s.contains_index(index))
                };
                if emit {
                    indices.push(index);
                }
            }
        }
        Ok(indices)
    }
}

/// Numeric selector stored as sorted, disjoint inclusive intervals.
/// Storage scales with the number of input terms, even for wide ranges.
#[derive(Debug, Clone)]
pub struct NumericIdSet(Vec<(i32, i32)>);

impl NumericIdSet {
    /// Parse the same IDs as [`parse_numeric_id_selector`] without expanding them.
    /// Empty terms are ignored and descending ranges are normalized.
    ///
    /// # Errors
    /// Returns an error when a nonempty term is neither an integer nor a range.
    pub fn parse(value: &str, label: &str) -> MsResult<Self> {
        parse_numeric_id_ranges(value, label).map(Self)
    }

    /// Whether the selector names no IDs.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Test membership in logarithmic time. An empty set contains no IDs.
    pub fn contains(&self, id: i32) -> bool {
        ranges_contain(&self.0, id)
    }
}

/// Maximum IDs materialized by [`parse_numeric_id_selector`].
const MAX_EXPANDED_NUMERIC_IDS: u64 = 1_000_000;

/// Maximum spectral-window clauses materialized by [`parse_spw_selector`].
const MAX_EXPANDED_SPW_SELECTORS: u64 = 65_536;

fn inclusive_interval_len(start: i32, end: i32) -> u64 {
    (i64::from(end) - i64::from(start)) as u64 + 1
}

/// Parse a CASA-style numeric id selector such as `0,2~4`.
///
/// # Errors
/// Returns an error if a nonempty term is malformed or if the expanded ID
/// count exceeds `1_000_000` (use [`NumericIdSet::parse`] for unbounded spans).
pub fn parse_numeric_id_selector(value: &str, label: &str) -> MsResult<Vec<i32>> {
    let ranges = parse_numeric_id_ranges(value, label)?;
    let total = ranges.iter().fold(0u64, |acc, &(start, end)| {
        acc.saturating_add(inclusive_interval_len(start, end))
    });
    if total > MAX_EXPANDED_NUMERIC_IDS {
        return Err(MsError::InvalidInput(format!(
            "{label} selector expands to more than {MAX_EXPANDED_NUMERIC_IDS} IDs; use NumericIdSet for unbounded ranges"
        )));
    }
    let mut ids = Vec::with_capacity(total as usize);
    for (start, end) in ranges {
        ids.extend(start..=end);
    }
    Ok(ids)
}

/// Legacy numeric selectors normalize range direction before expansion.
pub(crate) fn parse_numeric_id_ranges(value: &str, label: &str) -> MsResult<Vec<(i32, i32)>> {
    let ranges = value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| numeric_id_interval(part, label))
        .collect::<MsResult<Vec<_>>>()?;
    Ok(canonical_numeric_ranges(ranges))
}

fn numeric_id_interval(part: &str, label: &str) -> MsResult<(i32, i32)> {
    if let Some(range) = parse_numeric_range(part) {
        return Ok(range);
    }
    part.parse::<i32>().map(|id| (id, id)).map_err(|_| {
        MsError::VersionError(format!(
            "{label} selector {part:?} is not a supported numeric id or range"
        ))
    })
}

/// Intersect inclusive legacy IDs with the catalogue before expansion.
#[cfg(any(unix, test))]
pub(crate) fn catalogue_ids(
    value: &str,
    label: &str,
    count: usize,
) -> MsResult<impl Iterator<Item = u32> + use<>> {
    let limit = count.min(i32::MAX as usize + 1) as u32;
    Ok(parse_numeric_id_ranges(value, label)?
        .into_iter()
        .flat_map(move |(lo, hi)| {
            let stop = (i64::from(hi) + 1).max(0) as u32;
            lo.max(0) as u32..limit.min(stop)
        }))
}

/// Whole-window flag summary selectors accept one ID or ascending interval
/// per nonempty term. Keep the bounds compact regardless of their width.
#[cfg(all(unix, feature = "msv4"))]
pub(crate) fn parse_flag_summary_window_ranges(value: &str) -> MsResult<Vec<(i32, i32)>> {
    let ranges = value
        .split(',')
        .map(|term| {
            let (first, last) = term.split_once('~').unwrap_or((term, term));
            let invalid = || MsError::InvalidInput(format!("invalid spw selector term {term:?}"));
            let (start, end) = (
                row_id_number(first).ok_or_else(invalid)?,
                row_id_number(last).ok_or_else(invalid)?,
            );
            if start > end {
                return Err(invalid());
            }
            Ok((start, end))
        })
        .collect::<MsResult<Vec<_>>>()?;
    Ok(canonical_numeric_ranges(ranges))
}

/// Parse CASA's numeric scan/observation list into compact inclusive intervals.
/// A term may be a nonnegative ID, an ascending range, a comparison, or a pair
/// of strict or inclusive bounds. Terms combine by union. Valid bounds that
/// can match no ID contribute no interval. Storage is bounded by term count.
///
/// # Errors
///
/// A malformed term, an ID outside the nonnegative signed 32-bit range, or
/// equal or reversed bounds in a paired comparison or a range.
pub fn parse_numeric_row_id_ranges(value: &str, label: &str) -> MsResult<Vec<(i32, i32)>> {
    let mut ranges = Vec::new();
    for term in value.split(',') {
        let (start, end) = row_id_interval(trim_row_id_space(term)).ok_or_else(|| {
            MsError::InvalidInput(format!("invalid {label} selector term {term:?}"))
        })?;
        if start <= end {
            // A nonempty interval has both endpoints in the physical ID
            // range. The wider intermediate represents strict empty bounds.
            ranges.push((start as i32, end as i32));
        }
    }
    Ok(canonical_numeric_ranges(ranges))
}

pub(super) fn trim_row_id_space(text: &str) -> &str {
    text.trim_matches([' ', '\t', '\n'])
}

/// Expand the six comparison productions in MSScanGram and MSObservationGram
/// to intervals without constructing their auxiliary list of individual IDs.
pub(super) fn row_id_number(text: &str) -> Option<i32> {
    let digits = trim_row_id_space(text);
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

pub(super) fn row_id_interval(term: &str) -> Option<(i64, i64)> {
    let number = |text| row_id_number(text).map(i64::from);
    if let Some((lower, upper)) = term.split_once('&') {
        let upper = trim_row_id_space(upper);
        let (lower, upper, exclude) = if let Some(lower) = lower.strip_prefix(">=") {
            (lower, upper.strip_prefix("<=")?, 0)
        } else {
            (lower.strip_prefix('>')?, upper.strip_prefix('<')?, 1)
        };
        let (lower, upper) = (number(lower)?, number(upper)?);
        return (lower < upper).then_some((lower + exclude, upper - exclude));
    }
    if let Some((start, end)) = term.split_once('~') {
        let (start, end) = (number(start)?, number(end)?);
        return (start < end).then_some((start, end));
    }

    // CASA compares the signed MAIN column. Only the input literal is
    // required to be nonnegative.
    let min = i64::from(i32::MIN);
    let max = i64::from(i32::MAX);
    match term.as_bytes() {
        [b'<', b'=', ..] => Some((min, number(&term[2..])?)),
        [b'>', b'=', ..] => Some((number(&term[2..])?, max)),
        [b'<', ..] => Some((min, number(&term[1..])? - 1)),
        [b'>', ..] => Some((number(&term[1..])? + 1, max)),
        _ => {
            let id = number(term)?;
            Some((id, id))
        }
    }
}

/// Membership in sorted, disjoint intervals from `canonical_numeric_ranges`.
pub(super) fn ranges_contain(ranges: &[(i32, i32)], id: i32) -> bool {
    let slot = ranges.partition_point(|&(_, end)| end < id);
    ranges.get(slot).is_some_and(|&(start, _)| start <= id)
}

pub(super) fn canonical_numeric_ranges(mut values: Vec<(i32, i32)>) -> Vec<(i32, i32)> {
    values.sort_unstable();
    let mut count = 0;
    for index in 0..values.len() {
        let (start, end) = values[index];
        if count > 0 && start <= values[count - 1].1.saturating_add(1) {
            values[count - 1].1 = values[count - 1].1.max(end);
        } else {
            values[count] = (start, end);
            count += 1;
        }
    }
    values.truncate(count);
    values
}

/// Parse a CASA-style spectral-window selector.
///
/// Supported forms include:
/// - `0`
/// - `2~17`
/// - `0:4~13`
/// - `2~17:4~13`
/// - `0:4~9;12~14`
/// - `0:0~10^2`
///
/// # Errors
/// Returns an error if the expression is empty or malformed, or if the
/// expanded window count exceeds `65_536`.
pub fn parse_spw_selector(value: &str) -> MsResult<Vec<SpwSelector>> {
    let clauses = parse_spw_ranges(value)?;
    let total = clauses.iter().fold(0u64, |acc, clause| {
        acc.saturating_add(inclusive_interval_len(
            *clause.windows.start(),
            *clause.windows.end(),
        ))
    });
    if total > MAX_EXPANDED_SPW_SELECTORS {
        return Err(MsError::InvalidInput(format!(
            "spw selector expands to more than {MAX_EXPANDED_SPW_SELECTORS} spectral windows"
        )));
    }
    let mut selectors = Vec::with_capacity(total as usize);
    for clause in clauses {
        selectors.extend(clause.windows.map(|spw_id| SpwSelector {
            spw_id,
            channels: clause.channels.clone(),
        }));
    }
    Ok(selectors)
}

/// Keep each window interval compact until the consumer knows its catalogue.
#[derive(Debug, Clone)]
pub(crate) struct SpwRange {
    pub(crate) windows: std::ops::RangeInclusive<i32>,
    pub(crate) channels: Option<ChannelSelection>,
}

impl SpwRange {
    pub(crate) fn first_invalid_window(&self, count: usize) -> Option<i32> {
        first_invalid_id(*self.windows.start(), *self.windows.end(), count)
    }
}

pub(super) fn window_intervals(clauses: &[SpwRange]) -> Vec<(i32, i32)> {
    canonical_numeric_ranges(
        clauses
            .iter()
            .map(|clause| (*clause.windows.start(), *clause.windows.end()))
            .collect(),
    )
}

/// An unresolved request can only use the numeric window IDs as a proxy
/// for DDIDs. Keep ranges compact even when no catalogue is available.
pub(super) fn window_predicate(clauses: &[SpwRange]) -> String {
    id_predicate(
        "DATA_DESC_ID",
        clauses
            .iter()
            .map(|clause| (*clause.windows.start(), *clause.windows.end())),
    )
}

pub(super) fn id_predicate(
    column: &str,
    intervals: impl IntoIterator<Item = (i32, i32)>,
) -> String {
    let mut singles = Vec::new();
    let mut terms = Vec::new();
    for (first, last) in intervals {
        if first == last {
            singles.push(first.to_string());
        } else {
            terms.push(format!("({column} >= {first} AND {column} <= {last})"));
        }
    }
    if !singles.is_empty() {
        terms.push(format!("{column} IN [{}]", singles.join(",")));
    }
    match terms.len() {
        0 => "FALSE".to_string(),
        1 => terms.pop().unwrap(),
        _ => format!("({})", terms.join(" OR ")),
    }
}

/// A second criterion narrows an existing selection. An empty intersection
/// is distinct from the absence of either selector.
pub(super) fn restrict_ids(ranges: &mut Option<Vec<(i32, i32)>>, ids: &[i32]) {
    let matching = ids
        .iter()
        .copied()
        .filter(|&id| {
            ranges
                .as_ref()
                .is_none_or(|items| ranges_contain(items, id))
        })
        .map(|id| (id, id))
        .collect();
    *ranges = Some(canonical_numeric_ranges(matching));
}

pub(super) fn first_invalid_id(first: i32, last: i32, count: usize) -> Option<i32> {
    if first < 0 || first as usize >= count {
        Some(first)
    } else if last as usize >= count {
        Some(count as i32)
    } else {
        None
    }
}

pub(crate) fn parse_spw_ranges(value: &str) -> MsResult<Vec<SpwRange>> {
    let mut selectors = Vec::new();
    for raw_part in value.split(',') {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        let (spw_text, channel_text) = match part.split_once(':') {
            Some((spw, channels)) => (spw.trim(), Some(channels.trim())),
            None => (part, None),
        };
        if spw_text.is_empty() {
            return Err(MsError::VersionError(format!(
                "spw selector {part:?} does not start with a numeric spectral-window id"
            )));
        }
        let (start, end) = numeric_id_interval(spw_text, "spw")?;
        let channels = match channel_text {
            Some(text) if !text.is_empty() => Some(parse_channel_selection(text)?),
            _ => None,
        };
        selectors.push(SpwRange {
            windows: start..=end,
            channels,
        });
    }
    if selectors.is_empty() {
        return Err(MsError::VersionError("spw selector was empty".to_string()));
    }
    Ok(selectors)
}

fn parse_channel_selection(value: &str) -> MsResult<ChannelSelection> {
    let mut segments = Vec::<ChannelSelectionSegment>::new();
    for raw_segment in value.split(';') {
        let segment = raw_segment.trim();
        if segment.is_empty() {
            continue;
        }
        // MSSpwGram IndexRange replaces the step on each CARET. Validate
        // every token even if a later one replaces it.
        let mut parts = segment.split('^');
        let base = parts.next().unwrap().trim();
        let mut stride = 1;
        for part in parts {
            let step = part.trim();
            stride = match step.parse::<usize>() {
                Ok(n) if base.contains('~') => n.max(1),
                Err(_) if base.contains('~') && step.parse::<isize>().is_ok_and(|n| n <= 0) => 1,
                _ => {
                    return Err(MsError::VersionError(format!(
                        "channel selector segment {segment:?} requires a range and integer stride"
                    )));
                }
            };
        }
        let (start, end) = match base.split_once('~') {
            Some((start, end)) => {
                let start = start.trim().parse::<i32>().map_err(|_| {
                    MsError::VersionError(format!(
                        "channel selector segment {segment:?} has an invalid start channel"
                    ))
                })?;
                let end = end.trim().parse::<i32>().map_err(|_| {
                    MsError::VersionError(format!(
                        "channel selector segment {segment:?} has an invalid end channel"
                    ))
                })?;
                (start, end)
            }
            None => {
                let channel = base.parse::<i32>().map_err(|_| {
                    MsError::VersionError(format!(
                        "channel selector segment {segment:?} is not a supported channel id or range"
                    ))
                })?;
                (channel, channel)
            }
        };
        segments.push(ChannelSelectionSegment { start, end, stride });
    }
    if segments.is_empty() {
        return Err(MsError::VersionError(
            "channel selector was empty".to_string(),
        ));
    }
    Ok(ChannelSelection { segments })
}

/// One element of a CASA `intent` selector: a `STATE_ID` (from a number or
/// a range `a~b`), or an `OBS_MODE` pattern, matched against a whole
/// `OBS_MODE`, with `*` matching any run of characters
/// ([`IntentSelector::matches`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IntentSelector {
    /// A state number.
    State(i32),
    /// Inclusive state numbers in ascending order, kept compact until
    /// the consumer can check them against its state catalogue.
    StateRange(i32, i32),
    /// An `OBS_MODE` pattern.
    Mode(String),
}

impl IntentSelector {
    /// Whether this element selects `obs_mode` as a pattern does; a state
    /// number matches no mode.
    #[must_use]
    pub fn matches(&self, obs_mode: &str) -> bool {
        match self {
            Self::State(_) | Self::StateRange(..) => false,
            Self::Mode(pattern) => super::parser::matches_simple_glob(pattern, obs_mode),
        }
    }
}

/// The elements of the CASA `intent` selector `text`: comma-separated state
/// numbers, state ranges and `OBS_MODE` patterns, in order, empty elements
/// skipped.
#[must_use]
pub fn parse_intent_selector(text: &str) -> Vec<IntentSelector> {
    let mut selectors = Vec::new();
    for part in text
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        if let Some((start, end)) = parse_numeric_range(part) {
            selectors.push(IntentSelector::StateRange(start, end));
        } else if let Ok(id) = part.parse::<i32>() {
            selectors.push(IntentSelector::State(id));
        } else {
            selectors.push(IntentSelector::Mode(part.to_string()));
        }
    }
    selectors
}

pub(super) fn parse_numeric_range_endpoints(value: &str) -> Option<(i32, i32)> {
    let (start, end) = value.split_once('~')?;
    Some((
        start.trim().parse::<i32>().ok()?,
        end.trim().parse::<i32>().ok()?,
    ))
}

pub(super) fn parse_numeric_range(value: &str) -> Option<(i32, i32)> {
    let (start, end) = parse_numeric_range_endpoints(value)?;
    let (start, end) = if start <= end {
        (start, end)
    } else {
        (end, start)
    };
    Some((start, end))
}

pub(super) fn dedup_i32(values: Vec<i32>) -> Vec<i32> {
    values
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intent_state_ranges_remain_compact() {
        use IntentSelector::{Mode, State, StateRange};
        let terms = parse_intent_selector(" 2,2147483647~0, ,CAL*, -2~-1 ");
        assert_eq!(
            terms,
            [
                State(2),
                StateRange(0, i32::MAX),
                Mode("CAL*".into()),
                StateRange(-2, -1)
            ]
        );
        assert!(!terms[1].matches("0"));
        assert!(terms[2].matches("CALIBRATE_PHASE"));
    }

    #[test]
    fn numeric_intervals_are_bounded_by_terms_and_preserve_the_grammar() {
        let ranges = parse_numeric_id_ranges("0~2147483647", "scan").unwrap();
        assert_eq!(ranges, [(0, i32::MAX)]);
        assert_eq!(
            ranges.capacity(),
            parse_numeric_id_ranges("0~1", "scan").unwrap().capacity()
        );
        assert_eq!(
            parse_numeric_id_ranges("9, 3~1, 2~5,, 8,2147483647~2147483646", "scan").unwrap(),
            [(1, 5), (8, 9), (i32::MAX - 1, i32::MAX)]
        );
        assert_eq!(
            parse_numeric_id_selector("3~1,2,,7", "scan").unwrap(),
            [1, 2, 3, 7]
        );
        assert_eq!(
            parse_numeric_id_ranges("-2147483648~2147483647", "scan").unwrap(),
            [(i32::MIN, i32::MAX)]
        );
        for text in [">1", "*", "1~2~3", "2147483648", "x"] {
            assert!(parse_numeric_id_ranges(text, "scan").is_err());
        }
    }

    #[test]
    fn row_id_ranges_apply_casas_strict_bounds_without_changing_legacy_ids() {
        assert_eq!(
            parse_numeric_row_id_ranges("1,3~5,4", "scan").unwrap(),
            [(1, 1), (3, 5)]
        );
        assert_eq!(
            parse_numeric_row_id_ranges("0~2147483647", "observation").unwrap(),
            [(0, i32::MAX)]
        );
        for value in ["1~1", "3~1", "-1", "-1~3", "0~0"] {
            assert!(
                parse_numeric_row_id_ranges(value, "scan").is_err(),
                "{value}"
            );
            assert!(
                parse_numeric_row_id_ranges(value, "observation").is_err(),
                "{value}"
            );
        }
        assert_eq!(
            parse_numeric_id_selector("1~1,3~1", "legacy").unwrap(),
            [1, 2, 3]
        );
        assert_eq!(parse_numeric_range("1~0"), Some((0, 1)));
        assert_eq!(parse_numeric_range("0~0"), Some((0, 0)));
    }

    #[test]
    fn row_id_lexical_rules_preserve_legacy_numeric_syntax() {
        for text in [
            "", " ", ",1", "1,", "1,,2", ",", "+1", "+0~1", "0~+1", "none", "None",
        ] {
            assert!(
                parse_numeric_row_id_ranges(text, "scan").is_err(),
                "{text:?}"
            );
            assert!(
                parse_numeric_row_id_ranges(text, "observation").is_err(),
                "{text:?}"
            );
        }
        assert_eq!(
            parse_numeric_row_id_ranges(" 1 , 3 ~ 5 ", "scan").unwrap(),
            [(1, 1), (3, 5)]
        );
        assert_eq!(
            parse_numeric_id_selector(",+1,1,,+2~+3,", "legacy").unwrap(),
            [1, 2, 3]
        );
        assert!(parse_numeric_id_selector(" ", "legacy").unwrap().is_empty());
    }

    #[test]
    fn secondary_criteria_intersect_explicit_ids() {
        let mut ranges = Some(parse_numeric_id_ranges("1~2147483647", "state").unwrap());
        restrict_ids(&mut ranges, &[2, 0, 1, 4]);
        assert_eq!(ranges.as_deref(), Some([(1, 2), (4, 4)].as_slice()));
        restrict_ids(&mut ranges, &[3]);
        assert_eq!(id_predicate("STATE_ID", ranges.unwrap()), "FALSE");
    }

    #[test]
    fn numeric_set_preserves_empty_terms_and_signed_limits() {
        let empty = NumericIdSet::parse(" , ", "scan").unwrap();
        assert!(empty.is_empty());
        assert!(!empty.contains(0));
        let ids = NumericIdSet::parse("2147483647~3,4~5,-2147483648~-1", "scan").unwrap();
        assert_eq!(ids.0, [(i32::MIN, -1), (3, i32::MAX)]);
        for id in [i32::MIN, -1, 3, i32::MAX] {
            assert!(ids.contains(id));
        }
        assert!(!ids.contains(2));
        assert!(NumericIdSet::parse("1~x", "scan").is_err());
    }

    #[test]
    fn numeric_membership_handles_gaps_and_large_reversed_intervals() {
        let intervals = parse_numeric_id_ranges("2147483647~9,4,2~3,-7", "scan").unwrap();
        for id in [-7, 2, 3, 4, 9, i32::MAX] {
            assert!(ranges_contain(&intervals, id));
        }
        for id in [i32::MIN, -6, 0, 1, 5, 8] {
            assert!(!ranges_contain(&intervals, id));
        }
        assert!(!ranges_contain(&[], 0));
    }

    #[test]
    fn parse_numeric_id_selector_deduplicates_ranges() {
        let parsed = parse_numeric_id_selector("0,2~4,3", "spw").unwrap();
        assert_eq!(parsed, vec![0, 2, 3, 4]);
    }

    #[test]
    fn parse_spw_selector_with_channel_range() {
        let parsed = parse_spw_selector("0:4~13").unwrap();
        assert_eq!(
            parsed,
            vec![SpwSelector {
                spw_id: 0,
                channels: Some(ChannelSelection {
                    segments: vec![ChannelSelectionSegment {
                        start: 4,
                        end: 13,
                        stride: 1,
                    }],
                }),
            }]
        );
    }

    #[test]
    fn parse_spw_selector_expands_spw_range_with_shared_channel_selection() {
        let parsed = parse_spw_selector("2~4:4~6").unwrap();
        assert_eq!(
            parsed
                .iter()
                .map(|selector| selector.spw_id)
                .collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
        for selector in parsed {
            assert_eq!(
                selector.channels.unwrap().indices(8).unwrap(),
                vec![4, 5, 6]
            );
        }
    }

    #[test]
    fn parse_spw_selector_with_gap_and_stride() {
        let parsed = parse_spw_selector("0:4~9;12~14,1:0~10^2").unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].spw_id, 0);
        assert_eq!(
            parsed[0].channels.as_ref().unwrap().indices(20).unwrap(),
            vec![4, 5, 6, 7, 8, 9, 12, 13, 14]
        );
        assert_eq!(parsed[1].spw_id, 1);
        assert_eq!(
            parsed[1].channels.as_ref().unwrap().indices(20).unwrap(),
            vec![0, 2, 4, 6, 8, 10]
        );
    }

    #[test]
    fn channel_validation_keeps_huge_window_ranges_compact() {
        let clauses = parse_spw_ranges("2~2147483647:1~3,1~0:5,-2~4").unwrap();
        assert_eq!(clauses.len(), 3);
        assert_eq!(clauses[0].first_invalid_window(4), Some(4));
        assert_eq!(clauses[0].first_invalid_window(1), Some(2));
        assert_eq!(clauses[1].first_invalid_window(2), None);
        assert_eq!(clauses[2].first_invalid_window(4), Some(-2));
        assert!(clauses[0].windows.contains(&i32::MAX));
        assert!(parse_spw_ranges("0~2147483647:bad").is_err());
        assert_eq!(
            catalogue_ids("-8~-1,2147483647~2,3", "observation", 5)
                .unwrap()
                .collect::<Vec<_>>(),
            [2, 3, 4]
        );
        assert_eq!(
            catalogue_ids("0~2147483647", "observation", 0)
                .unwrap()
                .next(),
            None
        );
    }

    #[test]
    fn repeated_windows_keep_channel_clauses_in_order() {
        let clauses = parse_spw_selector("0:6~7,1:2~3,0:0~3,1,2,2:4~7,0:3~4").unwrap();
        let restrictions = SpwSelector::channel_restrictions(clauses);
        assert_eq!(restrictions.len(), 1);
        assert_eq!(restrictions[&0].indices(8).unwrap(), [6, 7, 0, 1, 2, 3, 4]);
        assert_eq!(
            restrictions[&0].indices_with_overlaps(8).unwrap(),
            [6, 7, 0, 1, 2, 3, 3, 4]
        );
    }

    #[test]
    fn channel_range_uses_last_stride_and_defaults_negative_steps() {
        for (text, expected) in [
            ("0:0~7^2^3", vec![0, 3, 6]),
            ("0:0~7^-2", (0..8).collect()),
            ("0:0~7^2^0", (0..8).collect()),
            ("0:0~7^2;1~7^2;0~7^3", vec![0, 2, 4, 6, 1, 3, 5, 7]),
            ("0:7~0^3;0~7", vec![7, 4, 1, 0, 2, 3, 5, 6]),
        ] {
            let parsed = parse_spw_selector(text).unwrap();
            assert_eq!(
                parsed[0].channels.as_ref().unwrap().indices(8).unwrap(),
                expected
            );
        }
        for text in ["0:2^2", "0:0~7^", "0:0~7^bad^2", "0:0~7^-+2"] {
            assert!(parse_spw_selector(text).is_err(), "{text}");
        }
    }

    #[test]
    fn channel_bounds_check_only_visited_indices() {
        let check = |value: &str, count| {
            parse_spw_selector(value).unwrap()[0]
                .channels
                .as_ref()
                .unwrap()
                .validate_bounds(count)
        };
        assert!(check("0:0~2147483647", 2147483648).is_ok());
        assert!(check("0:0~2147483647", 2147483647).is_err());
        assert!(check("0:2~9^4", 7).is_ok());
        assert!(check("0:2~9^4", 6).is_err());
        assert!(check("0:9~2^4", 9).is_err());
        assert!(check("0:9~2^4", 10).is_ok());
    }

    #[test]
    fn channel_stride_keeps_its_width_and_preserves_overlap_order() {
        let parsed =
            parse_spw_selector(&format!("0:2~7^{};7~2^{};2~4^0", usize::MAX, usize::MAX)).unwrap();
        let channels = parsed[0].channels.as_ref().unwrap();
        assert_eq!(channels.indices(8).unwrap(), [2, 7, 3, 4]);
        assert_eq!(channels.indices_with_overlaps(8).unwrap(), [2, 7, 2, 3, 4]);
        let mut segment = ChannelSelection {
            segments: vec![ChannelSelectionSegment {
                start: i32::MAX - 1,
                end: i32::MAX,
                stride: 2,
            }],
        };
        assert_eq!(
            segment.indices(i32::MAX as usize + 1).unwrap(),
            [i32::MAX as usize - 1]
        );
        segment.segments[0].stride = 0;
        assert!(segment.indices(usize::MAX).is_err());
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            parse_spw_selector("0:2~7^4294967296").unwrap()[0]
                .channels
                .as_ref()
                .unwrap()
                .indices(8)
                .unwrap(),
            [2]
        );
    }

    #[test]
    fn channel_selection_rejects_out_of_bounds_index() {
        let parsed = parse_spw_selector("0:4~13").unwrap();
        let error = parsed[0]
            .channels
            .as_ref()
            .unwrap()
            .indices(10)
            .unwrap_err();
        assert!(error.to_string().contains("exceeds spectral window"));
    }

    #[test]
    fn expanding_numeric_and_spw_selectors_reject_unbounded_ranges() {
        for expr in ["0~999999999", "-2147483648~2147483647", "0~1000000"] {
            let err = parse_numeric_id_selector(expr, "scan")
                .expect_err("huge numeric expansion must be refused");
            assert!(matches!(err, MsError::InvalidInput(_)), "{expr}: {err}");
        }
        assert_eq!(parse_numeric_id_selector("0~5", "scan").unwrap().len(), 6);

        for expr in ["0~999999999:0~10", "0~65536", "0~40000,100000~140000"] {
            let err = parse_spw_selector(expr).expect_err("huge SPW expansion must be refused");
            assert!(matches!(err, MsError::InvalidInput(_)), "{expr}: {err}");
        }
        assert_eq!(parse_spw_selector("0~10:1~2").unwrap().len(), 11);
    }

    #[test]
    fn channel_dedup_scales_linearly_and_preserves_order_across_many_segments() {
        let mut segments = Vec::new();
        for i in 0..300 {
            let start = (i % 16) as i32;
            segments.push(ChannelSelectionSegment {
                start,
                end: 127,
                stride: 2,
            });
        }
        segments.push(ChannelSelectionSegment {
            start: 127,
            end: 0,
            stride: 3,
        });
        let selection = ChannelSelection { segments };
        let deduped = selection.indices(128).unwrap();
        // Even channels 0..=126 arrive first (from i=0 start=0), then odd channels
        // 1..=127 (from i=1 start=1); all 128 channels appear exactly once.
        let mut expected: Vec<usize> = (0..128).step_by(2).collect();
        expected.extend((1..128).step_by(2));
        assert_eq!(deduped, expected);
        assert!(selection.indices_with_overlaps(128).unwrap().len() > deduped.len());
    }
}
