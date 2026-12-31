// SPDX-License-Identifier: LGPL-3.0-or-later
//! Internal selector parsing and TaQL construction for listobs-style selection.

#[cfg(all(unix, feature = "msv4"))]
use std::cmp::Ordering;
use std::{borrow::Cow, collections::BTreeMap};

use casa_core::quanta::MvTime;

use super::field_syntax::{
    borrow_field_rows, field_list, field_name_byte, field_selector_rows, field_terms,
};
use super::intent::MatchMode;
use crate::selection::antenna_expr::regex::FieldRegex;
use crate::selection::syntax::{canonical_numeric_ranges, dedup_i32, parse_numeric_id_ranges};
use crate::selection::{CompiledMsSelection, UvBound, UvBoundOp, UvSelectionRange, UvUnit};
use crate::subtables::{get_f64, has_column};
use crate::{MeasurementSet, MsError, MsResult};

use crate::listobs::{ListObsOptions, format_float_compact};

pub use super::field_syntax::field_selector_workspace_bytes;

/// Preserve the standard grammar's descending ranges and empty selector
/// semantics while sharing the CASA row predicate and range lookup.
fn legacy_ranges(
    text: &str,
    label: &str,
    column: &str,
    predicates: &mut Vec<String>,
) -> MsResult<Option<Vec<(i32, i32)>>> {
    let ranges = parse_numeric_id_ranges(text, label)?;
    if ranges.is_empty() {
        return Ok(None);
    }
    predicates.push(super::row_grammar::row_ids_predicate(column, &ranges));
    Ok(Some(ranges))
}

pub(crate) fn selection_from_options(
    ms: &MeasurementSet,
    options: &ListObsOptions,
    mut selection: CompiledMsSelection,
    grammar: super::RowGrammar,
    rows_per_block: Option<usize>,
    work: super::SelectionWork<'_>,
) -> MsResult<CompiledMsSelection> {
    use super::RowGrammar;

    let full_row_grammar = matches!(grammar, RowGrammar::Casa | RowGrammar::Transform);
    let flagdata = matches!(grammar, RowGrammar::FlagData { .. });
    let casa_time_grammar = full_row_grammar || flagdata;
    if let Some(field) = options.field.as_deref() {
        selection = selection.field(resolve_field_predicate(ms, field)?);
    }

    if full_row_grammar || flagdata {
        selection =
            super::row_grammar::apply(ms, selection, options, flagdata, work.retain_full_segments)?;
    }
    if !full_row_grammar {
        if !flagdata && let Some(spw) = options.spw.as_deref() {
            selection = selection.spw_selector(spw)?;
        }
        if !flagdata && let Some(scan) = options.scan.as_deref() {
            selection.casa_scan_ranges =
                legacy_ranges(scan, "scan", "SCAN_NUMBER", &mut selection.casa_taql_exprs)?;
        }
        if !flagdata && let Some(observation) = options.observation.as_deref() {
            selection.casa_observation_ranges = legacy_ranges(
                observation,
                "observation",
                "OBSERVATION_ID",
                &mut selection.casa_taql_exprs,
            )?;
        }
        if !flagdata && let Some(antenna) = options.antenna.as_deref() {
            selection = super::antenna_expr::apply_standard_selector(ms, selection, antenna)?;
        }
    }
    if grammar == RowGrammar::Transform || flagdata {
        selection = super::row_grammar::apply_array_feed_uv(ms, selection, options, flagdata)?;
    } else {
        if let Some(array) = options.array.as_deref() {
            selection.casa_array_ranges =
                legacy_ranges(array, "array", "ARRAY_ID", &mut selection.casa_taql_exprs)?;
        }
        super::row_grammar::apply_feed(ms, &mut selection, options.feed.as_deref())?;
    }
    if let Some(intent) = options.intent.as_deref() {
        let intent = if flagdata {
            super::row_grammar::flagdata_c_string(intent)
        } else {
            intent
        };
        if !flagdata || !intent.is_empty() {
            selection = apply_intent_selector(ms, selection, intent, flagdata)?;
        }
    }
    if let Some(correlation) = options.correlation.as_deref() {
        selection = apply_correlation_selector(ms, selection, correlation)?;
    }
    if grammar != RowGrammar::Transform
        && !flagdata
        && let Some(uvrange) = options.uvrange.as_deref()
    {
        selection = apply_uvrange_selector(ms, selection, uvrange)?;
    }
    if !casa_time_grammar && let Some(timerange) = options.timerange.as_deref() {
        selection = apply_timerange_selector(ms, selection, timerange, rows_per_block, work)?;
    }
    if let Some(msselect) = options.msselect.as_deref() {
        let trimmed = msselect.trim();
        if !trimmed.is_empty() {
            selection = selection.taql(trimmed);
        }
    }
    if casa_time_grammar && let Some(timerange) = options.timerange.as_deref() {
        let timerange = if flagdata {
            super::row_grammar::flagdata_c_string(timerange)
        } else {
            timerange
        };
        let agent_time_default_row = match grammar {
            RowGrammar::FlagData {
                agent_time_default_row,
            } => agent_time_default_row,
            _ => None,
        };
        selection = super::row_grammar::with_time(
            ms,
            selection,
            timerange,
            rows_per_block,
            agent_time_default_row,
            work,
        )?;
    }

    Ok(selection)
}

/// One FIELD row as the field selector reads it.
/// Row `i` of a slice of these is `FIELD_ID` `i`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FieldSelectorRow<'a> {
    /// The stored name; the selector compares it trimmed.
    pub name: &'a str,
    /// The stored CODE, used as a fallback when no NAME matches.
    pub code: Option<&'a str>,
    /// Whether the row is flagged: it matches no name, pattern or bound,
    /// following `MSFieldIndex`, though a numeric ID still selects it.
    pub flagged: bool,
}

/// Resolve a field selector over `fields`, a FIELD table's rows in row
/// order, as [`MeasurementSet::resolve_field_selector`] does over its own
/// FIELD table (preserving whitespace-only non-empty strings as literal
/// `MSFieldGram` tokens). An observation catalogue states the same rows, so a
/// consumer that holds one resolves fields without the MeasurementSet.
///
/// # Errors
///
/// As [`MeasurementSet::resolve_field_selector`], without its FIELD read.
pub fn resolve_field_selector_rows(
    fields: &[FieldSelectorRow<'_>],
    value: &str,
) -> MsResult<Vec<i32>> {
    if value.is_empty() {
        return Ok(Vec::new());
    }
    let ids = resolve_field_predicate_rows(fields, value)?;
    if ids.is_empty() {
        return Err(MsError::InvalidInput(format!(
            "field selector {value:?} did not match any existing fields"
        )));
    }
    Ok(ids)
}

impl MeasurementSet {
    /// Resolve a field selector using FIELD metadata, without scanning MAIN.
    ///
    /// Comma-separated IDs, inclusive numeric ranges, exact names, shell
    /// patterns, slash-delimited regexes and
    /// strict ID comparisons form a union as in CASA's `MSFieldGram` index list.
    /// The returned IDs are sorted and unique. Empty text returns an empty
    /// list, the selection builder's convention for selecting every field.
    ///
    /// # Errors
    ///
    /// Unreadable FIELD metadata, invalid numeric ranges, a name/pattern matching
    /// no FIELD row, or a nonempty selection resolving to no existing fields.
    /// Slash regexes support positive and negative lookahead. Escapes
    /// outside a delimited pattern are refused.
    /// An out-of-range numeric ID tries its decimal text as a name or code.
    /// Only the FIELD rows themselves bound numeric range enumeration.
    /// Name matching trims stored names and
    /// excludes flagged FIELD rows, following `MSFieldIndex`.
    pub fn resolve_field_selector(&self, value: &str) -> MsResult<Vec<i32>> {
        if value.trim().is_empty() {
            return Ok(Vec::new());
        }
        let rows = field_selector_rows(self)?;
        resolve_field_selector_rows(&borrow_field_rows(&rows), value)
    }
}

/// Preserve the difference between no predicate and an explicit empty match.
/// Generic MS consumers allow empty results; imaging's public wrapper refuses them.
fn resolve_field_predicate(ms: &MeasurementSet, value: &str) -> MsResult<Option<Vec<i32>>> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    let rows = field_selector_rows(ms)?;
    resolve_field_predicate_rows(&borrow_field_rows(&rows), value).map(Some)
}

/// The FIELD rows of `fields` that the nonempty selector `value` names,
/// sorted and unique; possibly none.
fn resolve_field_predicate_rows(
    fields: &[FieldSelectorRow<'_>],
    value: &str,
) -> MsResult<Vec<i32>> {
    let mut ranges = Vec::new();
    let mut selected = vec![false; fields.len()];
    for raw_part in field_terms(field_list(value)?) {
        if raw_part.is_empty() {
            return Err(MsError::InvalidInput(format!(
                "empty term in field selector {value:?}"
            )));
        }
        let term = raw_part.trim_matches([' ', '\t', '\n']);
        if let Some(delimiter @ ('"' | '/')) = term.chars().next() {
            let pattern = field_delimited_pattern(raw_part, delimiter)?;
            for id in resolve_field_pattern(fields, &pattern, delimiter == '/')? {
                selected[id as usize] = true;
            }
            continue;
        }
        if term.starts_with(['<', '>']) {
            select_field_comparison(fields, raw_part, &mut selected)?;
            continue;
        }
        if let Some(range) = field_id_range(term)? {
            ranges.push(range);
            continue;
        }

        let name = raw_part.trim_matches(' ');
        if !raw_part.bytes().all(field_name_byte) {
            // SIDENTIFIER has a different alphabet and may consume leading
            // or trailing tabs and newlines. stripWhite then removes spaces
            // only, including when it leaves an empty identifier.
            if (term.is_empty() && !raw_part.contains(' ')) || !term.bytes().all(field_pattern_byte)
            {
                return Err(MsError::InvalidInput(format!(
                    "invalid bare FIELD term {raw_part:?}"
                )));
            }
            for id in resolve_field_pattern(fields, name, false)? {
                selected[id as usize] = true;
            }
            continue;
        }
        let matching = field_ids_by_name_or_code(
            fields,
            |value| Ok(value == name),
            |code| Ok(code.trim_matches(' ') == name),
        )?;
        if matching.is_empty() {
            return Err(MsError::VersionError(format!(
                "field selector name {name:?} did not match any FIELD rows"
            )));
        }
        for id in matching {
            selected[id as usize] = true;
        }
    }
    select_numeric_fields(fields, ranges, &mut selected);
    let mut ids = Vec::with_capacity(selected.iter().filter(|&&holds| holds).count());
    ids.extend(
        selected
            .into_iter()
            .enumerate()
            .filter_map(|(id, holds)| holds.then_some(id as i32)),
    );
    Ok(ids)
}

fn field_pattern_byte(byte: u8) -> bool {
    byte != b'.' && (field_name_byte(byte) || b"$'*?".contains(&byte))
}

fn field_delimited_pattern(raw: &str, delimiter: char) -> MsResult<Cow<'_, str>> {
    let invalid = || {
        if delimiter == '"' {
            MsError::InvalidInput(format!(
                "invalid or unterminated quoted field selector {raw:?}"
            ))
        } else {
            MsError::InvalidInput(format!("invalid slash-delimited FIELD regex {raw:?}"))
        }
    };
    let body = raw
        .strip_prefix(delimiter)
        .and_then(|text| text.strip_suffix(delimiter))
        .filter(|text| !text.contains(delimiter))
        .ok_or_else(invalid)?;
    // In QS and RS, the lexer's default rule consumes these characters
    // without appending them to the token.
    if body.contains(['\\', '\n']) {
        Ok(Cow::Owned(body.replace(['\\', '\n'], "")))
    } else {
        Ok(Cow::Borrowed(body))
    }
}

/// Check the unsigned decimal tokens before attempting a FIELD name. A sign
/// is part of an identifier, and an overflowing decimal is an invalid ID.
fn field_id_range(term: &str) -> MsResult<Option<(i32, i32)>> {
    let decimal = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    let (start, end) = if let Some((start, end)) = term.split_once('~') {
        (
            start.trim_end_matches([' ', '\t', '\n']),
            end.trim_start_matches([' ', '\t', '\n']),
        )
    } else if decimal(term) {
        (term, term)
    } else {
        return Ok(None);
    };
    if !decimal(start) || !decimal(end) {
        return Err(MsError::InvalidInput(format!(
            "invalid FIELD ID range {term:?}"
        )));
    }
    let integer = |text: &str| {
        text.parse::<i32>().map_err(|_| {
            MsError::InvalidInput(format!(
                "FIELD ID {text} does not fit in a signed 32-bit integer"
            ))
        })
    };
    let (start, end) = (integer(start)?, integer(end)?);
    if end < start {
        return Err(MsError::InvalidInput(format!(
            "descending FIELD ID range {term:?}"
        )));
    }
    Ok(Some((start, end)))
}

/// MSFieldGram accepts LT INT, GT INT and GT INT AMPERSAND LT INT.
fn select_field_comparison(
    fields: &[FieldSelectorRow<'_>],
    text: &str,
    selected: &mut [bool],
) -> MsResult<()> {
    let integer = |digits: &str| {
        let digits = digits.trim_matches([' ', '\t', '\n']);
        digits
            .bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| digits.parse::<i32>().ok())
            .flatten()
    };
    let bounds = match text.as_bytes().first() {
        Some(b'<') => integer(&text[1..]).map(|upper| (-1, Some(upper))),
        Some(b'>') => {
            let tail = &text[1..];
            match tail.split_once("&<") {
                Some((low, high)) => integer(low).zip(integer(high)).map(|(l, h)| (l, Some(h))),
                None => integer(tail).map(|lower| (lower, None)),
            }
        }
        _ => None,
    };
    let (lower, upper) = bounds.ok_or_else(|| {
        MsError::InvalidInput(format!("invalid FIELD ID comparison {text:?} (#54)"))
    })?;
    let mut matched = false;
    for (index, field) in fields.iter().enumerate() {
        let Ok(row) = i32::try_from(index) else { break };
        if !field.flagged && row > lower && upper.is_none_or(|upper| row < upper) {
            selected[index] = true;
            matched = true;
        }
    }
    if !matched {
        return Err(MsError::InvalidInput(format!(
            "FIELD ID comparison {text:?} did not match any unflagged FIELD rows"
        )));
    }
    Ok(())
}

/// MSFieldIndex keeps an in-range ID. For other numbers, it uses the first
/// unflagged decimal NAME, then the first unflagged decimal CODE. Search the
/// stored labels in the requested intervals, so their numeric width does
/// not control how much work the fallback does.
fn select_numeric_fields(
    fields: &[FieldSelectorRow<'_>],
    ranges: Vec<(i32, i32)>,
    selected: &mut [bool],
) {
    let Some(last) = fields.len().checked_sub(1) else {
        return;
    };
    let last = i32::try_from(last).unwrap_or(i32::MAX);
    let ranges = canonical_numeric_ranges(ranges);
    for &(start, end) in &ranges {
        if start <= last {
            selected[start as usize..=end.min(last) as usize].fill(true);
        }
    }
    if ranges.last().is_none_or(|&(_, end)| end <= last) {
        return;
    }

    let rows = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| !field.flagged);
    let names = rows
        .clone()
        .map(|(row, field)| (row, field.name.trim_matches(' ')));
    let codes = rows.filter_map(|(row, field)| Some((row, field.code?.trim_matches(' '))));
    let mut aliases = BTreeMap::new();
    for (row, text) in names.chain(codes) {
        if !text.bytes().all(|byte| byte.is_ascii_digit())
            || (text.len() > 1 && text.starts_with('0'))
        {
            continue;
        }
        let Ok(number) = text.parse::<i32>() else {
            continue;
        };
        if number <= last {
            continue;
        }
        let index = ranges.partition_point(|&(_, end)| end < number);
        if ranges.get(index).is_some_and(|&(start, _)| start <= number) {
            aliases.entry(number).or_insert(row as i32);
        }
    }
    for row in aliases.into_values() {
        selected[row as usize] = true;
    }
}

/// A FIELD pattern matches a complete trimmed NAME or, if none match,
/// a complete CODE as stored.
fn resolve_field_pattern(
    fields: &[FieldSelectorRow<'_>],
    pattern: &str,
    regex: bool,
) -> MsResult<Vec<i32>> {
    let matcher = FieldRegex::compile(pattern, regex).map_err(MsError::InvalidInput)?;
    let matches = |text: &str| {
        matcher.matches(text).map_err(|error| {
            MsError::InvalidInput(format!("matching FIELD regex {pattern:?}: {error}"))
        })
    };
    let ids = field_ids_by_name_or_code(fields, matches, matches)?;
    if ids.is_empty() {
        return Err(MsError::VersionError(format!(
            "field selector pattern {pattern:?} did not match any field names or codes"
        )));
    }
    Ok(ids)
}

fn field_ids_by_name_or_code(
    fields: &[FieldSelectorRow<'_>],
    matches_name: impl Fn(&str) -> MsResult<bool>,
    matches_code: impl Fn(&str) -> MsResult<bool>,
) -> MsResult<Vec<i32>> {
    let rows = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| !field.flagged);
    let mut ids = Vec::new();
    for (row, field) in rows.clone() {
        if matches_name(field.name.trim_matches(' '))? {
            ids.push(row as i32);
        }
    }
    if ids.is_empty() {
        for (row, field) in rows {
            if let Some(code) = field.code
                && matches_code(code)?
            {
                ids.push(row as i32);
            }
        }
    }
    Ok(ids)
}

fn apply_intent_selector(
    ms: &MeasurementSet,
    mut selection: CompiledMsSelection,
    value: &str,
    flagdata: bool,
) -> MsResult<CompiledMsSelection> {
    let mode = if flagdata {
        MatchMode::FlagData
    } else {
        MatchMode::Task
    };
    let state_ids = parse_state_selector_with_mode(ms, value, mode)?;
    if state_ids.is_empty() {
        return Err(MsError::VersionError(format!(
            "intent selector {value:?} did not match any STATE rows"
        )));
    }
    selection = selection.state(&state_ids);
    Ok(selection)
}

fn apply_correlation_selector(
    ms: &MeasurementSet,
    mut selection: CompiledMsSelection,
    value: &str,
) -> MsResult<CompiledMsSelection> {
    let requested_codes = parse_correlation_selector(value)?;
    selection.correlation_types = requested_codes.clone();
    let polarization = ms.polarization()?;
    let data_description = ms.data_description()?;
    let mut matching_ddids = Vec::new();
    for row in 0..data_description.row_count() {
        let pol_id = data_description.polarization_id(row)?;
        if pol_id < 0 {
            continue;
        }
        let corr_types = polarization.corr_type(pol_id as usize)?;
        if requested_codes
            .iter()
            .any(|code| corr_types.iter().any(|candidate| candidate == code))
        {
            matching_ddids.push(row as i32);
        }
    }
    if matching_ddids.is_empty() {
        return Err(MsError::VersionError(format!(
            "correlation selector {value:?} did not match any DATA_DESCRIPTION rows"
        )));
    }
    selection = selection.data_description(&dedup_i32(matching_ddids));
    Ok(selection)
}

fn apply_uvrange_selector(
    ms: &MeasurementSet,
    mut selection: CompiledMsSelection,
    value: &str,
) -> MsResult<CompiledMsSelection> {
    let ranges = parse_uvrange_selector(value)?;
    let taql = build_uvrange_taql(ms, &ranges)?;
    selection.uv_ranges.extend(ranges);
    selection.uv_taql_exprs.push(taql);
    Ok(selection)
}

fn apply_timerange_selector(
    ms: &MeasurementSet,
    mut selection: CompiledMsSelection,
    value: &str,
    rows_per_block: Option<usize>,
    work: super::SelectionWork<'_>,
) -> MsResult<CompiledMsSelection> {
    let taql = build_timerange_taql(ms, &selection, value, rows_per_block, work)?;
    selection = selection.taql(&taql);
    Ok(selection)
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct TimeSelectionDefaults {
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: f64,
    exposure_seconds: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
struct PartialTimeSpec {
    year: Option<i32>,
    month: Option<u32>,
    day: Option<u32>,
    hour: Option<u32>,
    minute: Option<u32>,
    second: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct ResolvedTimeSpec {
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: f64,
}

/// One strict comparison in the standard listobs-style TIME selection law.
#[cfg(all(unix, feature = "msv4"))]
#[derive(Clone, Copy)]
pub(crate) struct AbsoluteTimeComparison {
    direction: Ordering,
    bound_mjd_s: f64,
}

#[cfg(all(unix, feature = "msv4"))]
impl AbsoluteTimeComparison {
    pub(crate) fn holds(self, time_mjd_s: f64) -> bool {
        time_mjd_s.partial_cmp(&self.bound_mjd_s) == Some(self.direction)
    }
}

/// Resolve a strict UTC comparison without looking for a default MAIN row.
/// The MSSelection grammar makes these bounds inclusive. The summary instead
/// follows the executing standard selector's strict TaQL comparison.
#[cfg(all(unix, feature = "msv4"))]
pub(crate) fn resolve_absolute_time_comparison(text: &str) -> MsResult<AbsoluteTimeComparison> {
    let unsupported = || {
        MsError::VersionError(
            "MSv4 summary timerange requires one strict < or > comparison with a fully qualified UTC YYYY/MM/DD/hh:mm:ss[.fraction] timestamp".into(),
        )
    };
    let text = text.trim();
    let direction = match text.as_bytes().first() {
        Some(b'<') => Ordering::Less,
        Some(b'>') => Ordering::Greater,
        _ => return Err(unsupported()),
    };
    let timestamp = text[1..].trim();
    const WHOLE_TIMESTAMP: &str = "0000/00/00/00:00:00";
    let (whole, fraction) = timestamp
        .split_once('.')
        .map_or((timestamp, None), |(whole, fraction)| {
            (whole, Some(fraction))
        });
    let whole_matches = whole.len() == WHOLE_TIMESTAMP.len()
        && whole
            .bytes()
            .zip(WHOLE_TIMESTAMP.bytes())
            .all(|(actual, expected)| {
                if expected == b'0' {
                    actual.is_ascii_digit()
                } else {
                    actual == expected
                }
            });
    let fraction_matches = fraction.is_none_or(|digits| {
        !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
    });
    if !whole_matches || !fraction_matches {
        return Err(unsupported());
    }
    let PartialTimeSpec {
        year: Some(year),
        month: Some(month),
        day: Some(day),
        hour: Some(hour),
        minute: Some(minute),
        second: Some(second),
    } = parse_partial_time_spec(timestamp)?
    else {
        return Err(unsupported());
    };
    let resolved = ResolvedTimeSpec {
        year,
        month,
        day,
        hour,
        minute,
        second,
    }
    .validated()?;
    // Match the bound actually emitted to TaQL, including its rounding.
    let bound_mjd_s = format_float_compact(resolved.as_mjd_seconds(), 6)
        .parse()
        .expect("a validated UTC timestamp has finite MJD seconds");
    Ok(AbsoluteTimeComparison {
        direction,
        bound_mjd_s,
    })
}

impl TimeSelectionDefaults {
    fn from_mjd_seconds(time_mjd_s: f64, exposure_seconds: f64) -> MsResult<Self> {
        if !time_mjd_s.is_finite() {
            return Err(MsError::InvalidInput(
                "timerange default TIME must be finite".to_string(),
            ));
        }
        if !exposure_seconds.is_finite() || exposure_seconds < 0.0 {
            return Err(MsError::InvalidInput(
                "timerange default EXPOSURE must be finite and nonnegative".to_string(),
            ));
        }
        let day_index = (time_mjd_s / 86_400.0).floor();
        let mut time_of_day = time_mjd_s - day_index * 86_400.0;
        let mut day_offset = 0.0;
        if time_of_day < 0.0 {
            time_of_day = 0.0;
        } else if time_of_day >= 86_400.0 {
            time_of_day = 0.0;
            day_offset = 1.0;
        }
        let calendar = MvTime::from_mjd_days(day_index + day_offset);
        let whole_seconds = (time_of_day.floor() as u32).min(86_399);
        let hour = whole_seconds / 3_600;
        let minute = (whole_seconds / 60) % 60;
        let second =
            (time_of_day - f64::from(hour * 3_600 + minute * 60)).clamp(0.0, 60.0_f64.next_down());
        Ok(Self {
            year: calendar.year(),
            month: calendar.month(),
            day: calendar.month_day(),
            hour,
            minute,
            second,
            exposure_seconds,
        })
    }
}

fn build_timerange_taql(
    ms: &MeasurementSet,
    selection: &CompiledMsSelection,
    value: &str,
    rows_per_block: Option<usize>,
    work: super::SelectionWork<'_>,
) -> MsResult<String> {
    let defaults = timerange_defaults(ms, selection, rows_per_block, work)?;
    let clauses = value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| build_timerange_clause(part, defaults))
        .collect::<MsResult<Vec<_>>>()?;
    if clauses.is_empty() {
        return Err(MsError::VersionError(
            "timerange selector was empty".to_string(),
        ));
    }
    Ok(format!("({})", clauses.join(" OR ")))
}

fn timerange_defaults(
    ms: &MeasurementSet,
    selection: &CompiledMsSelection,
    rows_per_block: Option<usize>,
    work: super::SelectionWork<'_>,
) -> MsResult<TimeSelectionDefaults> {
    let row = selection
        .first_match(ms, rows_per_block, work)?
        .ok_or_else(|| {
            MsError::VersionError("timerange selection produced an empty row set".to_string())
        })?;
    let table = ms.main_table();
    let time = get_f64(table, row, "TIME")?;
    let exposure_seconds = if has_column(table, "EXPOSURE") {
        get_f64(table, row, "EXPOSURE")?
    } else {
        0.1
    };
    TimeSelectionDefaults::from_mjd_seconds(time, exposure_seconds)
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum TimeBound {
    Ge(f64),
    Le(f64),
    Gt(f64),
    Lt(f64),
    Range(f64, f64),
    Near(f64, f64),
}

impl TimeBound {
    pub(crate) fn contains(self, mjd_seconds: f64) -> bool {
        match self {
            Self::Ge(start) => mjd_seconds >= start,
            Self::Le(end) => mjd_seconds <= end,
            Self::Gt(start) => mjd_seconds > start,
            Self::Lt(end) => mjd_seconds < end,
            Self::Range(start, end) => mjd_seconds >= start && mjd_seconds <= end,
            Self::Near(center, tol) => (mjd_seconds - center).abs() <= tol,
        }
    }
}

pub(crate) fn parse_time_bounds(
    selector: &str,
    first_mjd_seconds: f64,
    exposure_seconds: f64,
) -> MsResult<Vec<TimeBound>> {
    let defaults = TimeSelectionDefaults::from_mjd_seconds(first_mjd_seconds, exposure_seconds)?;
    let mut bounds = Vec::new();
    for raw_clause in selector.split(',') {
        let clause = raw_clause.trim();
        if clause.is_empty() {
            continue;
        }
        bounds.push(parse_time_bound(clause, defaults)?);
    }
    if bounds.is_empty() {
        return Err(MsError::VersionError(
            "timerange selector was empty".to_string(),
        ));
    }
    Ok(bounds)
}

fn parse_time_bound(value: &str, defaults: TimeSelectionDefaults) -> MsResult<TimeBound> {
    if let Some(rest) = value.strip_prefix(">=") {
        let time = resolve_time_spec(parse_partial_time_spec(rest)?, defaults, None)?;
        return Ok(TimeBound::Ge(time.as_mjd_seconds()));
    }
    if let Some(rest) = value.strip_prefix("<=") {
        let time = resolve_time_spec(parse_partial_time_spec(rest)?, defaults, None)?;
        return Ok(TimeBound::Le(time.as_mjd_seconds()));
    }
    if let Some(rest) = value.strip_prefix('>') {
        let time = resolve_time_spec(parse_partial_time_spec(rest)?, defaults, None)?;
        return Ok(TimeBound::Gt(time.as_mjd_seconds()));
    }
    if let Some(rest) = value.strip_prefix('<') {
        let time = resolve_time_spec(parse_partial_time_spec(rest)?, defaults, None)?;
        return Ok(TimeBound::Lt(time.as_mjd_seconds()));
    }
    if let Some((left, right)) = value.split_once('~') {
        let start = resolve_time_spec(parse_partial_time_spec(left)?, defaults, None)?;
        let end = resolve_time_spec(parse_partial_time_spec(right)?, defaults, Some(start))?;
        if end.as_mjd_seconds() < start.as_mjd_seconds() {
            return Err(MsError::VersionError(format!(
                "timerange selector {value:?} has an end before its start"
            )));
        }
        return Ok(TimeBound::Range(
            start.as_mjd_seconds(),
            end.as_mjd_seconds(),
        ));
    }
    if let Some((left, right)) = value.split_once('+') {
        let start = resolve_time_spec(parse_partial_time_spec(left)?, defaults, None)?;
        let duration_seconds = parse_duration_seconds(right)?;
        return Ok(TimeBound::Range(
            start.as_mjd_seconds(),
            start.as_mjd_seconds() + duration_seconds,
        ));
    }
    let center = resolve_time_spec(parse_partial_time_spec(value)?, defaults, None)?;
    Ok(TimeBound::Near(
        center.as_mjd_seconds(),
        defaults.exposure_seconds / 2.0,
    ))
}

fn build_timerange_clause(value: &str, defaults: TimeSelectionDefaults) -> MsResult<String> {
    match parse_time_bound(value, defaults)? {
        TimeBound::Ge(v) => Ok(format!("(TIME >= {})", format_float_compact(v, 6))),
        TimeBound::Le(v) => Ok(format!("(TIME <= {})", format_float_compact(v, 6))),
        TimeBound::Gt(v) => Ok(format!("(TIME > {})", format_float_compact(v, 6))),
        TimeBound::Lt(v) => Ok(format!("(TIME < {})", format_float_compact(v, 6))),
        TimeBound::Range(a, b) => Ok(format!(
            "(TIME >= {} AND TIME <= {})",
            format_float_compact(a, 6),
            format_float_compact(b, 6)
        )),
        TimeBound::Near(center, tol) => Ok(format!(
            "(ABS(TIME - {}) <= {})",
            format_float_compact(center, 6),
            format_float_compact(tol, 6)
        )),
    }
}

fn parse_partial_time_spec(value: &str) -> MsResult<PartialTimeSpec> {
    let trimmed = value.trim().trim_matches('\'').trim_matches('"');
    if trimmed.is_empty() {
        return Err(MsError::VersionError(
            "timerange selector contains an empty time expression".to_string(),
        ));
    }

    let mut spec = PartialTimeSpec::default();
    if let Some((date_part, time_part)) = split_date_time_parts(trimmed) {
        parse_date_part(date_part, &mut spec)?;
        if let Some(time_part) = time_part {
            parse_time_part(time_part, &mut spec)?;
        }
        return Ok(spec);
    }

    parse_time_part(trimmed, &mut spec)?;
    Ok(spec)
}

fn split_date_time_parts(value: &str) -> Option<(&str, Option<&str>)> {
    if let Some((date, time)) = value.rsplit_once('T')
        && looks_like_date(date.trim())
    {
        return Some((date.trim(), Some(time.trim())));
    }
    if let Some((date, time)) = value.split_once(' ')
        && looks_like_date(date.trim())
    {
        return Some((date.trim(), Some(time.trim())));
    }
    let slash_count = value.matches('/').count();
    if slash_count >= 2 && !value.contains(':') {
        return Some((value.trim(), None));
    }
    if slash_count >= 2 {
        let (date, time) = value.rsplit_once('/')?;
        if looks_like_date(date.trim()) {
            return Some((date.trim(), Some(time.trim())));
        }
    }
    if looks_like_date(value) {
        return Some((value.trim(), None));
    }
    None
}

fn looks_like_date(value: &str) -> bool {
    let trimmed = value.trim();
    (trimmed.contains('/') && trimmed.split('/').count() >= 3)
        || (trimmed.contains('-')
            && trimmed.split('-').filter(|part| !part.is_empty()).count() >= 3
            && trimmed
                .chars()
                .any(|ch| ch.is_ascii_alphabetic() || ch.is_ascii_digit()))
}

fn parse_date_part(value: &str, spec: &mut PartialTimeSpec) -> MsResult<()> {
    let trimmed = value.trim();
    if trimmed.contains('/') {
        let parts = trimmed.split('/').map(str::trim).collect::<Vec<_>>();
        if parts.len() != 3 {
            return Err(MsError::VersionError(format!(
                "timerange date {value:?} is not a supported yyyy/mm/dd value"
            )));
        }
        spec.year = Some(parse_i32_component(parts[0], "year", value)?);
        spec.month = Some(parse_u32_component(parts[1], "month", value)?);
        spec.day = Some(parse_u32_component(parts[2], "day", value)?);
        return Ok(());
    }

    let normalized = trimmed.replace(' ', "-");
    let parts = normalized.split('-').map(str::trim).collect::<Vec<_>>();
    if parts.len() != 3 {
        return Err(MsError::VersionError(format!(
            "timerange date {value:?} is not a supported date expression"
        )));
    }
    if parts[1].chars().all(|ch| ch.is_ascii_digit()) {
        spec.year = Some(parse_i32_component(parts[0], "year", value)?);
        spec.month = Some(parse_u32_component(parts[1], "month", value)?);
        spec.day = Some(parse_u32_component(parts[2], "day", value)?);
    } else {
        spec.day = Some(parse_u32_component(parts[0], "day", value)?);
        spec.month = Some(parse_month_component(parts[1], value)?);
        spec.year = Some(parse_two_or_four_digit_year(parts[2], value)?);
    }
    Ok(())
}

fn parse_time_part(value: &str, spec: &mut PartialTimeSpec) -> MsResult<()> {
    let trimmed = value.trim();
    let parts = trimmed.split(':').map(str::trim).collect::<Vec<_>>();
    match parts.len() {
        2 => {
            spec.hour = Some(parse_u32_component(parts[0], "hour", value)?);
            spec.minute = Some(parse_u32_component(parts[1], "minute", value)?);
        }
        3 => {
            spec.hour = Some(parse_u32_component(parts[0], "hour", value)?);
            spec.minute = Some(parse_u32_component(parts[1], "minute", value)?);
            spec.second = Some(parse_f64_component(parts[2], "second", value)?);
        }
        _ => {
            return Err(MsError::VersionError(format!(
                "timerange time {value:?} is not a supported hh:mm[:ss] value"
            )));
        }
    }
    Ok(())
}

fn parse_duration_seconds(value: &str) -> MsResult<f64> {
    let trimmed = value.trim().trim_matches('\'').trim_matches('"');
    if trimmed.is_empty() {
        return Err(MsError::VersionError(
            "timerange interval is empty".to_string(),
        ));
    }
    let seconds = if trimmed.contains(':') {
        let parts = trimmed.split(':').map(str::trim).collect::<Vec<_>>();
        match parts.len() {
            2 => {
                let hours = parse_u32_component(parts[0], "hour", value)?;
                let minutes = parse_u32_component(parts[1], "minute", value)?;
                f64::from(hours) * 3_600.0 + f64::from(minutes) * 60.0
            }
            3 => {
                let hours = parse_u32_component(parts[0], "hour", value)?;
                let minutes = parse_u32_component(parts[1], "minute", value)?;
                let seconds = parse_f64_component(parts[2], "second", value)?;
                if seconds < 0.0 {
                    return Err(MsError::VersionError(format!(
                        "timerange interval {value:?} cannot have negative seconds"
                    )));
                }
                f64::from(hours) * 3_600.0 + f64::from(minutes) * 60.0 + seconds
            }
            _ => {
                return Err(MsError::VersionError(format!(
                    "timerange interval {value:?} is not a supported hh:mm[:ss] value"
                )));
            }
        }
    } else {
        trimmed.parse::<f64>().map_err(|_| {
            MsError::VersionError(format!(
                "timerange interval {value:?} is not a supported numeric duration"
            ))
        })?
    };
    if !seconds.is_finite() || seconds < 0.0 {
        return Err(MsError::VersionError(format!(
            "timerange interval {value:?} must be finite and nonnegative"
        )));
    }
    Ok(seconds)
}

fn resolve_time_spec(
    spec: PartialTimeSpec,
    defaults: TimeSelectionDefaults,
    reference: Option<ResolvedTimeSpec>,
) -> MsResult<ResolvedTimeSpec> {
    let reference = reference.unwrap_or(ResolvedTimeSpec {
        year: defaults.year,
        month: defaults.month,
        day: defaults.day,
        hour: defaults.hour,
        minute: defaults.minute,
        second: defaults.second,
    });
    ResolvedTimeSpec {
        year: spec.year.unwrap_or(reference.year),
        month: spec.month.unwrap_or(reference.month),
        day: spec.day.unwrap_or(reference.day),
        hour: spec.hour.unwrap_or(reference.hour),
        minute: spec.minute.unwrap_or(reference.minute),
        second: spec.second.unwrap_or(reference.second),
    }
    .validated()
}

impl ResolvedTimeSpec {
    fn utc_time(self) -> Option<MvTime> {
        MvTime::from_ymd_hms_utc(
            self.year,
            self.month,
            self.day,
            self.hour,
            self.minute,
            self.second,
        )
    }

    fn validated(self) -> MsResult<Self> {
        if self.utc_time().is_none() {
            return Err(MsError::VersionError(format!(
                "timerange resolved to an invalid UTC timestamp: {:04}-{:02}-{:02} {:02}:{:02}:{:06.3}",
                self.year, self.month, self.day, self.hour, self.minute, self.second
            )));
        }
        Ok(self)
    }

    fn as_mjd_seconds(self) -> f64 {
        self.utc_time().expect("validated time").as_mjd_seconds()
    }
}

fn parse_i32_component(value: &str, label: &str, original: &str) -> MsResult<i32> {
    value.parse::<i32>().map_err(|_| {
        MsError::VersionError(format!(
            "timerange {label} in {original:?} is not a valid integer"
        ))
    })
}

fn parse_u32_component(value: &str, label: &str, original: &str) -> MsResult<u32> {
    value.parse::<u32>().map_err(|_| {
        MsError::VersionError(format!(
            "timerange {label} in {original:?} is not a valid integer"
        ))
    })
}

fn parse_f64_component(value: &str, label: &str, original: &str) -> MsResult<f64> {
    let parsed = value.parse::<f64>().map_err(|_| {
        MsError::VersionError(format!(
            "timerange {label} in {original:?} is not a valid number"
        ))
    })?;
    if !parsed.is_finite() {
        return Err(MsError::VersionError(format!(
            "timerange {label} in {original:?} must be finite"
        )));
    }
    Ok(parsed)
}

fn parse_month_component(value: &str, original: &str) -> MsResult<u32> {
    match value.to_ascii_lowercase().as_str() {
        "jan" | "january" => Ok(1),
        "feb" | "february" => Ok(2),
        "mar" | "march" => Ok(3),
        "apr" | "april" => Ok(4),
        "may" => Ok(5),
        "jun" | "june" => Ok(6),
        "jul" | "july" => Ok(7),
        "aug" | "august" => Ok(8),
        "sep" | "sept" | "september" => Ok(9),
        "oct" | "october" => Ok(10),
        "nov" | "november" => Ok(11),
        "dec" | "december" => Ok(12),
        _ => Err(MsError::VersionError(format!(
            "timerange month in {original:?} is not a supported month name"
        ))),
    }
}

fn parse_two_or_four_digit_year(value: &str, original: &str) -> MsResult<i32> {
    let year = parse_i32_component(value, "year", original)?;
    let two_digit = value.len() < 3 && value.bytes().all(|byte| byte.is_ascii_digit());
    Ok(if two_digit { 2000 + year } else { year })
}

/// Resolve a CASA state or intent expression to STATE row IDs.
///
/// # Errors
/// Returns an error if the STATE subtable cannot be read, the expression is
/// malformed, or it matches no STATE rows.
pub fn parse_state_selector(ms: &MeasurementSet, value: &str) -> MsResult<Vec<i32>> {
    parse_state_selector_with_mode(ms, value, MatchMode::Task)
}

pub(super) fn parse_state_selector_with_mode(
    ms: &MeasurementSet,
    value: &str,
    mode: MatchMode,
) -> MsResult<Vec<i32>> {
    let state = ms.state()?;
    let modes = (0..state.row_count())
        .map(|row| Ok((state.string(row, "OBS_MODE")?, state.bool(row, "FLAG_ROW")?)))
        .collect::<MsResult<Vec<_>>>()?;
    super::intent::resolve(value, &modes, mode)
}

/// Parse a CASA correlation/Stokes selector string into Stokes enum codes.
///
/// # Errors
/// Returns [`MsError::VersionError`] if `value` is empty or contains an
/// unsupported Stokes/correlation name.
pub fn parse_correlation_selector(value: &str) -> MsResult<Vec<i32>> {
    fn strip_operator_prefix(token: &str) -> &str {
        let token = token.trim();
        [
            "ABS_", "ARG_", "REAL_", "IMAG_", "NORM_", "PHASE_", "AMP_", "ABS ", "ARG ", "REAL ",
            "IMAG ", "NORM ", "PHASE ", "AMP ",
        ]
        .into_iter()
        .find_map(|prefix| token.strip_prefix(prefix))
        .unwrap_or(token)
        .trim()
    }

    let mut codes = Vec::new();
    for raw_part in value.split(',') {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        let normalized = part
            .trim_matches('\'')
            .trim_matches('"')
            .to_ascii_uppercase();
        let product = strip_operator_prefix(&normalized);
        if product == "ALL" || product == "*" {
            codes.extend(1..=12);
            continue;
        }
        if product == "WVR" {
            codes.push(1);
            continue;
        }
        let Some(code) = stokes_code(product) else {
            return Err(MsError::VersionError(format!(
                "correlation selector {part:?} is not a supported Stokes/correlation name"
            )));
        };
        codes.push(code);
    }
    if codes.is_empty() {
        return Err(MsError::VersionError(
            "correlation selector was empty".to_string(),
        ));
    }
    Ok(dedup_i32(codes))
}

fn build_uvrange_taql(ms: &MeasurementSet, ranges: &[UvSelectionRange]) -> MsResult<String> {
    if ranges.is_empty() {
        return Err(MsError::VersionError(
            "uvrange selector was empty".to_string(),
        ));
    }
    let ddid_lambda_map = if ranges
        .iter()
        .any(|range| matches!(range.unit, UvUnit::Lambda(_)))
    {
        ddid_to_lambda_map(ms)?
    } else {
        Vec::new()
    };
    let clauses = ranges
        .iter()
        .map(|range| uvrange_clause(range, &ddid_lambda_map))
        .collect::<MsResult<Vec<_>>>()?;
    Ok(format!("({})", clauses.join(" OR ")))
}

pub(crate) fn parse_uvrange_selector(value: &str) -> MsResult<Vec<UvSelectionRange>> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(parse_uvrange_part)
        .collect()
}

fn parse_uvrange_part(value: &str) -> MsResult<UvSelectionRange> {
    for (prefix, is_lower, op) in [
        (">=", true, UvBoundOp::GreaterEqual),
        ("<=", false, UvBoundOp::LessEqual),
        (">", true, UvBoundOp::Greater),
        ("<", false, UvBoundOp::Less),
    ] {
        if let Some(rest) = value.strip_prefix(prefix) {
            let (parsed, unit) = parse_uv_bound_value(rest)?;
            return Ok(UvSelectionRange {
                lower: is_lower.then_some(UvBound { value: parsed, op }),
                upper: (!is_lower).then_some(UvBound { value: parsed, op }),
                unit: unit.unwrap_or(UvUnit::Meters(1.0)),
            });
        }
    }
    let (start, end, unit) = if let Some((start_raw, end_raw)) = value.split_once('~') {
        let (start, start_unit) = parse_uv_bound_value(start_raw)?;
        let (end, end_unit) = parse_uv_bound_value(end_raw)?;
        let unit = merge_uv_units(start_unit, end_unit)?;
        if start <= end {
            (start, end, unit)
        } else {
            (end, start, unit)
        }
    } else {
        let (parsed, unit) = parse_uv_bound_value(value)?;
        (parsed, parsed, unit.unwrap_or(UvUnit::Meters(1.0)))
    };
    Ok(UvSelectionRange {
        lower: Some(UvBound {
            value: start,
            op: UvBoundOp::GreaterEqual,
        }),
        upper: Some(UvBound {
            value: end,
            op: UvBoundOp::LessEqual,
        }),
        unit,
    })
}

fn parse_uv_bound_value(value: &str) -> MsResult<(f64, Option<UvUnit>)> {
    let trimmed = value.trim();
    let bytes = trimmed.as_bytes();
    let sign_len = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let mut split_at = sign_len;
    while bytes.get(split_at).is_some_and(u8::is_ascii_digit) {
        split_at += 1;
    }
    if bytes.get(split_at) == Some(&b'.') {
        split_at += 1;
        while bytes.get(split_at).is_some_and(u8::is_ascii_digit) {
            split_at += 1;
        }
    }
    if split_at > sign_len && matches!(bytes.get(split_at), Some(b'e' | b'E')) {
        let mut exp =
            split_at + 1 + usize::from(matches!(bytes.get(split_at + 1), Some(b'+' | b'-')));
        let digit_start = exp;
        while bytes.get(exp).is_some_and(u8::is_ascii_digit) {
            exp += 1;
        }
        if exp > digit_start {
            split_at = exp;
        }
    }
    let (number, suffix) = trimmed.split_at(split_at);
    if number.is_empty() {
        return Err(MsError::VersionError(format!(
            "uvrange selector {value:?} is missing a numeric bound"
        )));
    }
    let parsed = number.parse::<f64>().map_err(|_| {
        MsError::VersionError(format!(
            "uvrange selector {value:?} has an invalid numeric bound"
        ))
    })?;
    if !parsed.is_finite() || parsed < 0.0 {
        return Err(MsError::VersionError(format!(
            "uvrange selector {value:?} requires a finite nonnegative numeric bound"
        )));
    }
    let parsed = if parsed == 0.0 { 0.0 } else { parsed };
    let unit = if suffix.trim().is_empty() {
        None
    } else {
        Some(parse_uv_unit(suffix.trim())?)
    };
    Ok((parsed, unit))
}

fn parse_uv_unit(value: &str) -> MsResult<UvUnit> {
    match value.to_ascii_lowercase().as_str() {
        "m" => Ok(UvUnit::Meters(1.0)),
        "km" => Ok(UvUnit::Meters(1_000.0)),
        "lambda" => Ok(UvUnit::Lambda(1.0)),
        "klambda" => Ok(UvUnit::Lambda(1_000.0)),
        "mlambda" => Ok(UvUnit::Lambda(1_000_000.0)),
        "glambda" => Ok(UvUnit::Lambda(1_000_000_000.0)),
        other => Err(MsError::VersionError(format!(
            "uvrange unit {other:?} is not supported; use m, km, lambda, klambda, mlambda, or glambda"
        ))),
    }
}

fn merge_uv_units(left: Option<UvUnit>, right: Option<UvUnit>) -> MsResult<UvUnit> {
    match (left, right) {
        (Some(left), Some(right)) if left != right => Err(MsError::VersionError(
            "uvrange bounds must use the same unit".to_string(),
        )),
        (Some(unit), _) | (_, Some(unit)) => Ok(unit),
        (None, None) => Ok(UvUnit::Meters(1.0)),
    }
}

pub(super) fn ddid_to_lambda_map(ms: &MeasurementSet) -> MsResult<Vec<(i32, f64)>> {
    let dd = ms.data_description()?;
    let spw = ms.spectral_window()?;
    let mut mapping = Vec::new();
    for row in 0..dd.row_count() {
        let spw_id = dd.spectral_window_id(row)?;
        if spw_id < 0 {
            continue;
        }
        let ref_frequency_hz = spw.ref_frequency(spw_id as usize)?;
        if !ref_frequency_hz.is_finite() || ref_frequency_hz <= 0.0 {
            continue;
        }
        mapping.push((row as i32, 299_792_458.0 / ref_frequency_hz));
    }
    Ok(mapping)
}

fn uvrange_clause(range: &UvSelectionRange, ddid_lambda_map: &[(i32, f64)]) -> MsResult<String> {
    match range.unit {
        UvUnit::Meters(scale) => Ok(build_uvdist_condition(range, Some(scale))),
        UvUnit::Lambda(scale) => {
            let mut clauses = Vec::new();
            for &(ddid, lambda_m) in ddid_lambda_map {
                let scaled = lambda_m * scale;
                clauses.push(format!(
                    "(DATA_DESC_ID=={ddid} AND {})",
                    build_uvdist_condition(range, Some(scaled))
                ));
            }
            if clauses.is_empty() {
                return Err(MsError::VersionError(
                    "uvrange lambda selection could not resolve any DATA_DESCRIPTION rows"
                        .to_string(),
                ));
            }
            Ok(format!("({})", clauses.join(" OR ")))
        }
    }
}

fn build_uvdist_condition(range: &UvSelectionRange, lambda_m: Option<f64>) -> String {
    let distance_expr = "(SQUARE(UVW[1]) + SQUARE(UVW[2]))";
    let mut terms = Vec::new();
    for bound in [range.lower, range.upper].into_iter().flatten() {
        let squared = scale_uv_bound(bound.value, lambda_m);
        if !squared.is_finite() {
            let constant = match bound.op {
                UvBoundOp::Greater | UvBoundOp::GreaterEqual => "FALSE",
                UvBoundOp::Less | UvBoundOp::LessEqual => "TRUE",
            };
            terms.push(constant.to_string());
            continue;
        }
        let op = match bound.op {
            UvBoundOp::Greater => ">",
            UvBoundOp::GreaterEqual => ">=",
            UvBoundOp::Less => "<",
            UvBoundOp::LessEqual => "<=",
        };
        terms.push(format!("{distance_expr} {op} {squared:e}"));
    }
    if terms.is_empty() {
        "TRUE".to_string()
    } else {
        format!("({})", terms.join(" AND "))
    }
}

fn scale_uv_bound(value: f64, lambda_m: Option<f64>) -> f64 {
    let meters = lambda_m.map(|scale| value * scale).unwrap_or(value);
    meters * meters
}

pub(super) fn matches_simple_glob(pattern: &str, candidate: &str) -> bool {
    if !pattern.contains('*') {
        return pattern == candidate;
    }
    let mut rest = candidate;
    let parts = pattern.split('*').collect::<Vec<_>>();
    let anchored_start = !pattern.starts_with('*');
    let anchored_end = !pattern.ends_with('*');

    for (index, part) in parts.iter().enumerate() {
        if part.is_empty() {
            continue;
        }
        if index == 0 && anchored_start {
            if !rest.starts_with(part) {
                return false;
            }
            rest = &rest[part.len()..];
            continue;
        }
        if index == parts.len() - 1 && anchored_end {
            return rest.ends_with(part);
        }
        let Some(position) = rest.find(part) else {
            return false;
        };
        rest = &rest[position + part.len()..];
    }

    true
}

fn stokes_code(name: &str) -> Option<i32> {
    match name {
        "I" => Some(1),
        "Q" => Some(2),
        "U" => Some(3),
        "V" => Some(4),
        "RR" => Some(5),
        "RL" => Some(6),
        "LR" => Some(7),
        "LL" => Some(8),
        "XX" => Some(9),
        "XY" => Some(10),
        "YX" => Some(11),
        "YY" => Some(12),
        _ => None,
    }
}
