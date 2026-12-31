// SPDX-License-Identifier: LGPL-3.0-or-later
//! Canonical syntax and dataset-context validation for MeasurementSet selectors.

use casa_tables::taql::RecordExpressionType;

use crate::selection::syntax::{first_invalid_id, parse_numeric_id_ranges, parse_spw_ranges};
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
        // Resolve once against the catalogue. CASA retains partial matches
        // and permits out-of-range numbers as FIELD names or codes.
        MsSelectorKind::Field => return ms.resolve_field_selector(value).map(|_| ()),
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
        MsSelectorKind::MsSelect => {
            let (kind, _) = super::taql_selection::validate_predicate(
                ms,
                &format!("SELECT * WHERE ({value}\n)"),
                None,
            )?;
            if kind != RecordExpressionType::PossibleRowPredicate {
                return Err(MsError::InvalidInput(
                    "TaQL row predicate is not a Boolean scalar".to_string(),
                ));
            }
            return Ok(());
        }
        MsSelectorKind::ImageChannels => {
            let spw_id = context.spectral_window_id.ok_or_else(|| {
                MsError::InvalidInput(
                    "channel edit validation requires a selected spectral window".to_string(),
                )
            })?;
            if value.contains([',', ':']) {
                return Err(MsError::InvalidInput(format!(
                    "channel selector {value:?} cannot specify spectral-window separators"
                )));
            }
            return validate_spw_bounds(ms, &format!("{spw_id}:{value}"));
        }
    }

    request.compile(ms)?;
    if matches!(kind, MsSelectorKind::Antenna) {
        let ids = antenna_numeric_parts(value);
        validate_ids_below(&ids, "antenna", ms.antenna()?.row_count())?;
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::schema::{self, SubtableId};
    use crate::subtable_rows::{i, row_from_defs};

    #[test]
    fn selector_edits_check_large_intervals_without_expansion() {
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

    #[test]
    fn msselect_edit_validates_taql_syntax_columns_and_boolean_type() {
        let ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let check = |expr| {
            validate_ms_selector_edit(
                &ms,
                MsSelectorKind::MsSelect,
                expr,
                MsSelectorEditContext::default(),
            )
        };
        check("FIELD_ID == 0").unwrap();
        check("FIELD_ID == 0 # trailing comment").unwrap();
        for invalid in ["??? NOT TAQL", "NO_SUCH_COL == 1", "FIELD_ID + 1"] {
            assert!(check(invalid).is_err(), "{invalid} should be rejected");
        }
    }

    #[test]
    fn image_channels_edit_rejects_spw_separator_injection() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        for num_chan in [4, 4] {
            ms.subtable_mut(SubtableId::SpectralWindow)
                .unwrap()
                .add_row(row_from_defs(
                    schema::spectral_window::REQUIRED_COLUMNS,
                    &[("NUM_CHAN", i(num_chan))],
                ))
                .unwrap();
        }
        let ctx = MsSelectorEditContext {
            spectral_window_id: Some(0),
        };
        validate_ms_selector_edit(&ms, MsSelectorKind::ImageChannels, "0~2;3", ctx).unwrap();
        for injected in [",", "0~1,1:0~1", "0~1,1", "0:1", "0~4"] {
            assert!(
                validate_ms_selector_edit(&ms, MsSelectorKind::ImageChannels, injected, ctx)
                    .is_err(),
                "{injected} should be rejected"
            );
        }
    }
}
