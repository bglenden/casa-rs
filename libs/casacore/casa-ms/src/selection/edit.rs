// SPDX-License-Identifier: LGPL-3.0-or-later
//! Canonical syntax and dataset-context validation for MeasurementSet selectors.

use crate::selection::syntax::{
    first_invalid_id, parse_numeric_id_ranges, parse_numeric_id_selector, parse_spw_ranges,
};
use crate::{MeasurementSet, MsError, MsResult, MsSelection};

/// Selector fields accepted by [`validate_ms_selector_edit`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsSelectorKind {
    /// FIELD selection expression.
    Field,
    /// SPW and channel selection expression.
    SpectralWindow,
    /// TIME range selection expression.
    TimeRange,
    /// UV-distance selection expression.
    UvRange,
    /// ANTENNA/baseline selection expression.
    Antenna,
    /// SCAN selection expression.
    Scan,
    /// CORRELATION selection expression.
    Correlation,
    /// ARRAY selection expression.
    Array,
    /// OBSERVATION selection expression.
    Observation,
    /// STATE/intent selection expression.
    Intent,
    /// FEED selection expression.
    Feed,
    /// TaQL row selection expression.
    MsSelect,
    /// Single-SPW channel selection expression.
    ImageChannels,
}

/// Dataset context needed by selectors that are edited separately from SPW.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MsSelectorEditContext {
    /// Selected spectral-window id for a channel-only edit.
    pub spectral_window_id: Option<i32>,
}

/// Validate one selector with the same parser used by MeasurementSet execution.
///
/// This does not scan MAIN rows. It parses the full selector and resolves
/// subtable-owned names, units, correlation types, intents, and channel bounds.
pub fn validate_ms_selector_edit(
    ms: &MeasurementSet,
    kind: MsSelectorKind,
    value: &str,
    context: MsSelectorEditContext,
) -> MsResult<()> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(());
    }

    let mut request = MsSelection::default();
    match kind {
        MsSelectorKind::Field => request.field = Some(value.to_string()),
        MsSelectorKind::SpectralWindow => return validate_spw_bounds(ms, value),
        MsSelectorKind::TimeRange => request.timerange = Some(value.to_string()),
        MsSelectorKind::UvRange => request.uvrange = Some(value.to_string()),
        MsSelectorKind::Antenna => request.antenna = Some(value.to_string()),
        MsSelectorKind::Scan | MsSelectorKind::Array => {
            return parse_numeric_id_ranges(value, selector_label(kind)).map(|_| ());
        }
        MsSelectorKind::Correlation => request.correlation = Some(value.to_string()),
        MsSelectorKind::Observation => {
            let ranges = parse_numeric_id_ranges(value, "observation")?;
            let count = ms.observation()?.row_count();
            if let Some(id) = ranges
                .into_iter()
                .find_map(|(first, last)| first_invalid_id(first, last, count))
            {
                return Err(MsError::InvalidInput(format!(
                    "observation id {id} is not present in this MeasurementSet"
                )));
            }
            return Ok(());
        }
        MsSelectorKind::Intent => request.intent = Some(value.to_string()),
        MsSelectorKind::Feed => {
            validate_feed_ids(ms, value)?;
            return Ok(());
        }
        MsSelectorKind::MsSelect => request.msselect = Some(value.to_string()),
        MsSelectorKind::ImageChannels => {
            let spw_id = context.spectral_window_id.ok_or_else(|| {
                MsError::InvalidInput(
                    "channel edit validation requires a selected spectral window".to_string(),
                )
            })?;
            return validate_spw_bounds(ms, &format!("{spw_id}:{value}"));
        }
    }

    request.compile(ms)?;
    match kind {
        MsSelectorKind::Field => {
            let numeric = numeric_parts(value);
            validate_ids_below(&numeric, "field", ms.field()?.row_count())
        }
        MsSelectorKind::Antenna => {
            let ids = antenna_numeric_parts(value);
            validate_ids_below(&ids, "antenna", ms.antenna()?.row_count())
        }
        _ => Ok(()),
    }
}

fn validate_spw_bounds(ms: &MeasurementSet, value: &str) -> MsResult<()> {
    let clauses = parse_spw_ranges(value)?;
    let spectral_window = ms.spectral_window()?;
    let count = spectral_window.row_count();
    for clause in clauses {
        if let Some(id) = clause.first_invalid_window(count) {
            validate_ids_below(&[id], "spectral-window", count)?;
        }
        if let Some(channels) = clause.channels {
            for spw_id in clause.windows {
                let total =
                    usize::try_from(spectral_window.num_chan(spw_id as usize)?).map_err(|_| {
                        MsError::InvalidInput(format!(
                            "spectral-window {spw_id} has a negative channel count"
                        ))
                    })?;
                channels.validate_bounds(total)?;
            }
        }
    }
    Ok(())
}

fn numeric_parts(value: &str) -> Vec<i32> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|character| character.is_ascii_digit() || character == '~')
        })
        .flat_map(|part| parse_numeric_id_selector(part, "selector").unwrap_or_default())
        .collect()
}

fn antenna_numeric_parts(value: &str) -> Vec<i32> {
    value
        .split(',')
        .flat_map(|part| part.split("&&"))
        .filter_map(|part| part.trim().parse::<i32>().ok())
        .collect()
}

fn validate_ids_below(ids: &[i32], label: &str, upper: usize) -> MsResult<()> {
    for &id in ids {
        let id = usize::try_from(id)
            .map_err(|_| MsError::InvalidInput(format!("{label} id {id} is negative")))?;
        if id >= upper {
            return Err(MsError::InvalidInput(format!(
                "{label} id {id} is outside 0..{upper}"
            )));
        }
    }
    Ok(())
}

fn validate_feed_ids(ms: &MeasurementSet, value: &str) -> MsResult<()> {
    let ranges = parse_numeric_id_ranges(value, "feed")?;
    let feed = ms.feed()?;
    let mut allowed = std::collections::HashSet::new();
    for row in 0..feed.row_count() {
        allowed.insert(feed.i32(row, "FEED_ID")?);
    }
    for (first, last) in ranges {
        if let Some(id) = (first..=last).find(|id| !allowed.contains(id)) {
            return Err(MsError::InvalidInput(format!(
                "feed id {id} is not present in this MeasurementSet"
            )));
        }
    }
    Ok(())
}

fn selector_label(kind: MsSelectorKind) -> &'static str {
    match kind {
        MsSelectorKind::Scan => "scan",
        MsSelectorKind::Array => "array",
        _ => "selector",
    }
}

#[test]
fn selector_edits_check_large_intervals_without_expansion() {
    use crate::builder::MeasurementSetBuilder;
    let ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
    let check = |kind| {
        validate_ms_selector_edit(&ms, kind, "0~2147483647", MsSelectorEditContext::default())
    };
    for kind in [MsSelectorKind::Scan, MsSelectorKind::Array] {
        check(kind).unwrap();
    }
    for kind in [
        MsSelectorKind::SpectralWindow,
        MsSelectorKind::Observation,
        MsSelectorKind::Feed,
    ] {
        let error = check(kind).unwrap_err();
        assert!(error.to_string().contains("id 0 "), "{error}");
    }
}
