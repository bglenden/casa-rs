// SPDX-License-Identifier: LGPL-3.0-or-later
//! Connect the CASA selector grammars to the bounded row selection API.

use super::array_expr::ArraySelection;
use super::feed_expr::FeedSelection;
use super::syntax::{ChannelSelection, ChannelSelectionSegment, parse_numeric_row_id_ranges};
use super::uv_expr::UvDistanceSelection;
use std::collections::{BTreeMap, BTreeSet};

use super::spw_expr::SpwSelection;
use super::{
    BaselineSelection, CompiledMsSelection, MsSelectionReadBlock, SelectionWork, TimeCondition,
    TimeDefaults, TimeSelectorDefaults, default_selection_budget, int_list, resolve_time_selector,
    rows_per_block_for_budget,
};
use crate::subtables::has_column;
use crate::{ListObsOptions, MeasurementSet, MsError, MsResult};
use casa_core::ScalarValue;
use casa_tables::Table;

pub(super) fn apply(
    ms: &MeasurementSet,
    mut compiled: CompiledMsSelection,
    options: &ListObsOptions,
    flagdata: bool,
    retain_full_segments: bool,
) -> MsResult<CompiledMsSelection> {
    if let Some(text) = options.spw.as_deref().filter(|text| !text.is_empty()) {
        let spw = if flagdata {
            ms.resolve_flagdata_spw_selector(text)?
        } else {
            ms.resolve_spw_selector(text)?
        };
        compiled.spw_data_desc_ids = spw
            .row_data_descriptions()
            .map(|ids| ids.iter().map(|&id| id as i32).collect());
        compiled.spw_channel_selections = if flagdata {
            for warning in spw.warnings() {
                tracing::warn!(%warning, "SPW selection");
            }
            flagdata_channel_ranges(ms, &spw, false)?
        } else {
            channel_ranges(ms, &spw, retain_full_segments)?
        };
    }
    if let Some(text) = options.antenna.as_deref().filter(|text| !text.is_empty()) {
        let baseline = if flagdata {
            ms.resolve_antenna_selector_with_warnings(text)?
        } else {
            ms.resolve_antenna_selector(text)?
        };
        compiled.casa_taql_exprs.push(baseline_predicate(&baseline));
        compiled.casa_baseline = Some(baseline);
    }
    for (column, label, text, target) in [
        (
            "SCAN_NUMBER",
            "scan",
            options.scan.as_deref(),
            &mut compiled.casa_scan_ranges,
        ),
        (
            "OBSERVATION_ID",
            "observation",
            options.observation.as_deref(),
            &mut compiled.casa_observation_ranges,
        ),
    ] {
        let text = if flagdata {
            text.map(flagdata_c_string)
        } else {
            text
        };
        if let Some(text) = text.filter(|text| !text.is_empty()) {
            let text = if flagdata {
                flagdata_lexer_prefix(text)
            } else {
                text
            };
            let ranges = parse_numeric_row_id_ranges(text, label)?;
            compiled
                .casa_taql_exprs
                .push(row_ids_predicate(column, &ranges));
            *target = Some(ranges);
        }
    }
    Ok(compiled)
}

fn channel_ranges(
    ms: &MeasurementSet,
    spw: &SpwSelection,
    retain_full_segments: bool,
) -> MsResult<BTreeMap<i32, ChannelSelection>> {
    let windows = ms.spectral_window()?;
    let mut full_windows = BTreeSet::new();
    let mut selected = BTreeMap::<_, ChannelSelection>::new();
    for range in spw.channel_list() {
        let id = range.spw_id as i32;
        if !retain_full_segments
            && range.start == 0
            && range.step <= 1
            && windows.num_chan(range.spw_id)?.checked_sub(1) == Some(range.stop)
        {
            full_windows.insert(id);
            selected.remove(&id);
        } else if !full_windows.contains(&id) {
            selected
                .entry(id)
                .or_insert_with(|| ChannelSelection {
                    segments: Vec::new(),
                })
                .segments
                .push(ChannelSelectionSegment {
                    start: range.start,
                    end: range.stop,
                    stride: range.step.max(1) as usize,
                });
        }
    }
    Ok(selected)
}

/// Build the flag agent’s per-window channel ranges, retaining empty entries for excluded windows.
///
/// # Errors
/// Returns an error if the `SPECTRAL_WINDOW` subtable cannot be read.
pub fn flagdata_channel_ranges(
    ms: &MeasurementSet,
    spw: &SpwSelection,
    retain_full_segments: bool,
) -> MsResult<BTreeMap<i32, ChannelSelection>> {
    let mut ranges = channel_ranges(ms, spw, retain_full_segments)?;
    let named = spw
        .channel_list()
        .iter()
        .map(|range| range.spw_id)
        .collect::<BTreeSet<_>>();
    // Keep windows with no matching channels distinct from named windows
    // whose full channel axes were selected.
    for window in 0..ms.spectral_window()?.row_count() {
        if !named.contains(&window) {
            ranges.insert(
                window as i32,
                ChannelSelection {
                    segments: Vec::new(),
                },
            );
        }
    }
    Ok(ranges)
}

/// Return the expression prefix available to CASA’s NUL-terminated flag-agent parser.
pub fn flagdata_c_string(text: &str) -> &str {
    text.split_once('\0').map_or(text, |(prefix, _)| prefix)
}

/// CASA's flagdata row lexers stop at the first non-ASCII byte.
pub(crate) fn flagdata_lexer_prefix(text: &str) -> &str {
    text.split_once(|character: char| !character.is_ascii())
        .map_or(text, |(prefix, _)| prefix)
}

pub(super) fn apply_array_feed_uv(
    ms: &MeasurementSet,
    mut compiled: CompiledMsSelection,
    options: &ListObsOptions,
    flagdata: bool,
) -> MsResult<CompiledMsSelection> {
    let array = options.array.as_deref();
    let array = if flagdata {
        array.map(flagdata_c_string)
    } else {
        array
    };
    if let Some(text) = array.filter(|text| !text.is_empty()) {
        let ranges = if flagdata {
            // Flagging preserves the stored ARRAY_IDs and needs only their row predicate.
            parse_numeric_row_id_ranges(flagdata_lexer_prefix(text), "array")?
        } else {
            ArraySelection::parse(text)?.ranges
        };
        compiled
            .casa_taql_exprs
            .push(row_ids_predicate("ARRAY_ID", &ranges));
        compiled.casa_array_ranges = Some(ranges);
    }
    apply_feed(ms, &mut compiled, options.feed.as_deref())?;
    let uvrange = options.uvrange.as_deref();
    let uvrange = if flagdata {
        uvrange.map(flagdata_c_string)
    } else {
        uvrange
    };
    if let Some(text) = uvrange.filter(|text| !text.is_empty()) {
        let text = if flagdata {
            flagdata_lexer_prefix(text)
        } else {
            text
        };
        let selection = UvDistanceSelection::parse(ms, text)?;
        compiled.casa_taql_exprs.push(selection.to_taql());
        compiled.casa_uv = Some(selection);
    }
    Ok(compiled)
}

pub(super) fn apply_feed(
    ms: &MeasurementSet,
    selection: &mut CompiledMsSelection,
    feed: Option<&str>,
) -> MsResult<()> {
    if let Some(text) = feed.filter(|text| !text.is_empty()) {
        let feeds = FeedSelection::parse(ms, text)?;
        selection.casa_taql_exprs.push(feeds.to_taql());
        selection.casa_feed = Some(feeds);
    }
    Ok(())
}

pub(super) fn row_ids_predicate(column: &str, ranges: &[(i32, i32)]) -> String {
    disjunction(
        ranges
            .iter()
            .map(|&(start, end)| {
                if start == end {
                    format!("{column}=={start}")
                } else {
                    format!("({column}>={start} AND {column}<={end})")
                }
            })
            .collect(),
    )
}

pub(super) fn with_time(
    ms: &MeasurementSet,
    selection: CompiledMsSelection,
    text: &str,
    rows_per_block: Option<usize>,
    agent_time_default_row: Option<usize>,
    work: SelectionWork<'_>,
) -> MsResult<CompiledMsSelection> {
    if text.is_empty() {
        return Ok(selection);
    }
    let first = if let Some(original_first) = agent_time_default_row {
        flagdata_agent_time_row(ms, &selection, rows_per_block, original_first, work)?
    } else if selection.where_clauses().is_empty() {
        first_unflagged_time_row_checked(ms, rows_per_block, work)?
    } else {
        selection
            .first_match(ms, rows_per_block, work)?
            .unwrap_or(0)
    };
    work.check()?;
    let mut time = resolve_time_selector(text, time_defaults(ms.main_table(), first)?)?;
    // AgentFlagger tests the closed endpoints of getTimeList().
    if agent_time_default_row.is_some() {
        time.use_agent_intervals();
    }
    let terms = time.terms().iter().map(|term| match term.condition {
        TimeCondition::Near { time_s, tolerance_s } =>
            format!("ABS(TIME - {time_s}) <= {tolerance_s}"),
        TimeCondition::AtOrAfter { time_s } => format!("TIME >= {time_s}"),
        TimeCondition::AtOrBefore { time_s } => format!("TIME <= {time_s}"),
        TimeCondition::Within { lower_s, upper_s } =>
            format!("(TIME >= {lower_s} AND TIME <= {upper_s})"),
        TimeCondition::EdgeInclusive { lower_s, upper_s, edge_s } => {
            let edge = f64::from(edge_s);
            format!("((TIME > {lower_s} OR ABS(TIME - {lower_s}) < {edge}) AND (TIME < {upper_s} OR ABS(TIME - {upper_s}) < {edge}))")
        }
    }).collect();
    let mut selection = selection;
    selection.casa_taql_exprs.push(disjunction(terms));
    selection.casa_time = Some(time);
    Ok(selection)
}

fn time_defaults(table: &Table, first: usize) -> MsResult<TimeSelectorDefaults> {
    let row_count = table.row_count();
    if row_count == 0 {
        return Err(MsError::InvalidInput(
            "MAIN table has no rows for timerange defaults".to_string(),
        ));
    }
    if first >= row_count {
        return Err(MsError::InvalidInput(format!(
            "timerange default row {first} is outside MAIN table with {row_count} rows"
        )));
    }
    let rows = [first, 0];
    let rows = if first == 0 { &rows[..1] } else { &rows[..] };
    let float_column = |column: &str| {
        table
            .column_accessor(column)?
            .scalar_cells_owned_for_rows(rows)?
            .into_iter()
            .map(|value| match value {
                Some(ScalarValue::Float64(value)) => Ok(value),
                _ => Err(MsError::InvalidInput(format!(
                    "MAIN {column} must contain double-precision scalars"
                ))),
            })
            .collect::<MsResult<Vec<_>>>()
    };
    let times = float_column("TIME")?;
    if times.iter().any(|value| !value.is_finite()) {
        return Err(MsError::InvalidInput(
            "MAIN TIME must contain finite double-precision scalars".to_string(),
        ));
    }
    let exposures = if has_column(table, "EXPOSURE") {
        Some(float_column("EXPOSURE")?)
    } else {
        None
    };
    let at = |index| TimeDefaults {
        time_mjd_s: times[index],
        exposure_s: exposures.as_ref().map_or(0.1, |values| values[index]),
    };
    Ok(TimeSelectorDefaults {
        first_term: at(0),
        later_terms: at(rows.len() - 1),
    })
}

/// Find the first MAIN row available for the flag agent’s default epoch.
///
/// # Errors
/// Returns an error if the system memory budget cannot be computed or if
/// `FLAG_ROW` contains non-Boolean cells or cannot be read.
pub fn first_unflagged_time_row(ms: &MeasurementSet) -> MsResult<usize> {
    first_unflagged_time_row_checked(ms, None, SelectionWork::default())
}

fn first_unflagged_time_row_checked(
    ms: &MeasurementSet,
    rows_per_block: Option<usize>,
    work: SelectionWork<'_>,
) -> MsResult<usize> {
    let table = ms.main_table();
    if !has_column(table, "FLAG_ROW") {
        return Ok(0);
    }
    let budget = default_selection_budget()?;
    let limit = rows_per_block_for_budget(budget)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let limit = if work.cancellation.is_some() {
        limit.min(rows_per_block.unwrap_or(usize::MAX)).max(1)
    } else {
        limit
    };
    let flags = table.column_accessor("FLAG_ROW")?;
    let mut start = 0_usize;
    let mut block = 1_usize;
    while start < table.row_count() {
        work.check()?;
        let end = start.saturating_add(block).min(table.row_count());
        let rows = (start..end).collect::<Vec<_>>();
        for (row, flag) in rows
            .iter()
            .copied()
            .zip(flags.scalar_cells_owned_for_rows(&rows)?)
        {
            match flag {
                Some(ScalarValue::Bool(false)) => return Ok(row),
                Some(ScalarValue::Bool(true)) => {}
                _ => {
                    return Err(MsError::InvalidInput(format!(
                        "MAIN FLAG_ROW must contain a Boolean at row {row}"
                    )));
                }
            }
        }
        work.finished(MsSelectionReadBlock::TimeDefault(rows.len()));
        start = end;
        block = block.saturating_mul(2).min(limit);
    }
    Ok(0)
}

fn flagdata_agent_time_row(
    ms: &MeasurementSet,
    selection: &CompiledMsSelection,
    rows_per_block: Option<usize>,
    original_first: usize,
    work: SelectionWork<'_>,
) -> MsResult<usize> {
    // FlagAgentBase adds array, field, and scan to MSSelection before parsing
    // timerange. The remaining agent selectors are added afterwards.
    if selection.field_ids.is_none()
        && selection.casa_array_ranges.is_none()
        && selection.casa_scan_ranges.is_none()
    {
        return Ok(original_first);
    }
    let prefix = CompiledMsSelection {
        field_ids: selection.field_ids.clone(),
        casa_array_ranges: selection.casa_array_ranges.clone(),
        casa_scan_ranges: selection.casa_scan_ranges.clone(),
        ..CompiledMsSelection::default()
    };
    Ok(prefix.first_match(ms, rows_per_block, work)?.unwrap_or(0))
}

fn disjunction(terms: Vec<String>) -> String {
    if terms.is_empty() {
        "FALSE".to_string()
    } else {
        terms.join(" OR ")
    }
}

/// One compact condition per first antenna. The full grammar distinguishes
/// equal and unequal out-of-range IDs, so keep those cases in the predicate.
pub(super) fn baseline_predicate(selection: &BaselineSelection) -> String {
    let count = selection.antenna_count();
    let outside = |column| format!("({column}<0 OR {column}>={count})");
    let mut terms = Vec::new();
    for first in 0..=count {
        let mut accepted = Vec::new();
        let mut rejected = Vec::new();
        for second in 0..count {
            let ids = if selection.holds(first, second) {
                &mut accepted
            } else {
                &mut rejected
            };
            ids.push(second as i32);
        }
        let mut second_terms = Vec::new();
        if accepted.len() > rejected.len() {
            let existing = format!("(ANTENNA2>=0 AND ANTENNA2<{count})");
            second_terms.push(if rejected.is_empty() {
                existing
            } else {
                format!(
                    "({existing} AND NOT (ANTENNA2 IN [{}]))",
                    int_list(&rejected)
                )
            });
        } else if !accepted.is_empty() {
            second_terms.push(format!("ANTENNA2 IN [{}]", int_list(&accepted)));
        }

        let same = first == count && selection.holds(first, count);
        let different = selection.holds(first, count + 1);
        match (same, different, first == count) {
            (true, true, _) | (false, true, false) => second_terms.push(outside("ANTENNA2")),
            (true, false, _) => second_terms.push("ANTENNA2==ANTENNA1".into()),
            (false, true, true) => {
                second_terms.push(format!("({} AND ANTENNA2!=ANTENNA1)", outside("ANTENNA2")));
            }
            _ => {}
        }
        if !second_terms.is_empty() {
            let first_term = if first == count {
                outside("ANTENNA1")
            } else {
                format!("ANTENNA1=={first}")
            };
            terms.push(format!(
                "({first_term} AND ({}))",
                disjunction(second_terms)
            ));
        }
    }
    disjunction(terms)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::selection::parser::{
        parse_correlation_selector, parse_time_bounds, parse_uvrange_selector,
    };
    use crate::selection::{MsSelection, RowGrammar, parse_uv_distance_intervals};
    use crate::subtable_rows::{f, i, row_from_defs};
    use crate::{MeasurementSetBuilder, SubtableId, schema};
    use casa_core::cancellation::Cancellation;
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};

    #[test]
    fn standard_grammar_applies_feed_selection() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        for feed_id in [0, 1] {
            ms.subtable_mut(SubtableId::Feed)
                .unwrap()
                .add_row(row_from_defs(
                    schema::feed::REQUIRED_COLUMNS,
                    &[("FEED_ID", i(feed_id))],
                ))
                .unwrap();
        }
        for (f1, f2) in [(0, 0), (0, 1), (1, 1)] {
            ms.main_table_mut()
                .add_row(row_from_defs(
                    schema::main_table::REQUIRED_COLUMNS,
                    &[("FEED1", i(f1)), ("FEED2", i(f2))],
                ))
                .unwrap();
        }
        let req = MsSelection {
            feed: Some("1&&1".to_string()),
            ..MsSelection::default()
        };
        let compiled = req.compile(&ms).unwrap();
        assert_eq!(compiled.apply(&ms).unwrap(), vec![2]);
    }

    #[test]
    fn uvrange_handles_scientific_notation_rejects_negative_and_skips_subtables_for_meters() {
        let sci = parse_uv_distance_intervals("1e3~2.5E+3m, 1.5e-2km, >2e3lambda").unwrap();
        assert_eq!(sci.len(), 3);
        assert_eq!(sci[0].lower.unwrap().value, 1_000.0);
        assert_eq!(sci[0].upper.unwrap().value, 2_500.0);
        assert!(!sci[0].wavelengths);
        assert!((sci[1].lower.unwrap().value - 15.0).abs() < 1e-12);
        assert!(sci[2].wavelengths);
        assert_eq!(sci[2].lower.unwrap().value, 2_000.0);

        for invalid in [
            "-10m", ">-10m", "<-10m", "-100~50m", "1e400m", "1e308km", "e3m", "1em",
        ] {
            let err = parse_uv_distance_intervals(invalid)
                .expect_err("negative/overflowing/malformed uvrange must fail");
            assert!(
                matches!(err, MsError::InvalidInput(_)),
                "{invalid}: expected InvalidInput, got {err:?}"
            );
        }

        // Meter-only uvrange compiles without DATA_DESCRIPTION/SPECTRAL_WINDOW rows
        // and preserves tiny non-zero squared bounds + handles overflowed squared bounds.
        let ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let tiny = MsSelection {
            uvrange: Some("0.0001~0.0002m".to_string()),
            ..MsSelection::default()
        }
        .compile(&ms)
        .unwrap();
        let taql = tiny.to_taql();
        assert!(taql.contains("1e-8"), "{taql}");
        assert!(taql.contains("4e-8"), "{taql}");

        let huge = MsSelection {
            uvrange: Some("1e200~1e201m".to_string()),
            ..MsSelection::default()
        }
        .compile(&ms)
        .unwrap();
        assert!(!huge.to_taql().contains("inf"), "{}", huge.to_taql());
        assert!(huge.to_taql().contains("FALSE"), "{}", huge.to_taql());
        assert_eq!(parse_uvrange_selector("1e3m").unwrap().len(), 1);
    }

    #[test]
    fn ddid_to_lambda_map_skips_non_finite_ref_frequencies() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        for freq in [f64::NAN, f64::INFINITY, -1.0, 1.0e9] {
            ms.subtable_mut(SubtableId::SpectralWindow)
                .unwrap()
                .add_row(row_from_defs(
                    schema::spectral_window::REQUIRED_COLUMNS,
                    &[("REF_FREQUENCY", f(freq))],
                ))
                .unwrap();
        }
        for spw_id in 0..4 {
            ms.subtable_mut(SubtableId::DataDescription)
                .unwrap()
                .add_row(row_from_defs(
                    schema::data_description::REQUIRED_COLUMNS,
                    &[("SPECTRAL_WINDOW_ID", i(spw_id))],
                ))
                .unwrap();
        }
        let map = crate::selection::parser::ddid_to_lambda_map(&ms).unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(map[0].0, 3);
        assert!((map[0].1 - 0.299_792_458).abs() < 1e-12);
    }

    #[test]
    fn timerange_supports_uppercase_months_rejects_bad_durations_and_handles_sub_ulp_negatives() {
        let base_mjd = 5_000_000_000.0;
        for expr in [
            "15-OCT-2024",
            "15-OCTOBER-2024",
            "15-SEPT-2024",
            "15-AUGUST-2024",
            "15-OCT-2024T12:00:00",
            "15-OCT-2024 12:00:00",
        ] {
            assert!(
                parse_time_bounds(expr, base_mjd, 1.0).is_ok(),
                "{expr} should parse"
            );
        }
        for bad in [
            "10:00:00+-10",
            "10:00:00+NaN",
            "10:00:00+inf",
            "10:00:00+0:0:-5",
            "10:00:00+0:0:NaN",
            "10:00:00+0:0:inf",
        ] {
            assert!(
                parse_time_bounds(bad, base_mjd, 1.0).is_err(),
                "{bad} must be rejected"
            );
        }
        // Negative sub-ULP timestamp whose rem_euclid(86400) equals 86400.0 must
        // normalize cleanly to 1858-11-17 00:00:00 instead of hour 24.
        let sub_ulp = parse_time_bounds("1858/11/17", -1e-17, 1.0).unwrap();
        assert_eq!(sub_ulp.len(), 1);
        assert!(sub_ulp[0].contains(0.0));
        assert!(parse_time_bounds("10:00:00", f64::NAN, 1.0).is_err());
        assert!(parse_time_bounds("10:00:00", 0.0, -1.0).is_err());
    }

    #[test]
    fn standard_timerange_defaults_uses_first_match_and_respects_cancellation() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::array_variable("UVW", PrimitiveType::Float64, Some(1)),
        ])
        .unwrap();
        *ms.main_table_mut() = Table::with_schema(schema);
        // Row 0 has a valid 3-element UVW; row 1 has a corrupt 2-element UVW that
        // fails if the default-row search scans past row 0.
        for (time, uvw) in [
            (5_000_000_000.0, &[3.0, 4.0, 0.0][..]),
            (5_000_000_010.0, &[1.0, 2.0][..]),
        ] {
            ms.main_table_mut()
                .add_row(RecordValue::new(vec![
                    RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    RecordField::new(
                        "UVW",
                        Value::Array(ArrayValue::Float64(ndarray::arr1(uvw).into_dyn())),
                    ),
                ]))
                .unwrap();
        }
        let req = MsSelection {
            uvrange: Some("<10m".to_string()),
            timerange: Some(">00:00:00".to_string()),
            ..MsSelection::default()
        };
        let compiled = crate::selection::parser::selection_from_options(
            &ms,
            &req.to_summary_options(),
            CompiledMsSelection::new(),
            RowGrammar::Standard,
            Some(1),
            SelectionWork::default(),
        )
        .unwrap();
        assert!(!compiled.to_taql().is_empty());

        let cancel = Cancellation::new();
        cancel.cancel();
        let err = crate::selection::parser::selection_from_options(
            &ms,
            &req.to_summary_options(),
            CompiledMsSelection::new(),
            RowGrammar::Standard,
            Some(1),
            SelectionWork {
                cancellation: Some(&cancel),
                ..SelectionWork::default()
            },
        )
        .unwrap_err();
        assert!(matches!(err, MsError::Interrupted), "{err:?}");
    }

    #[test]
    fn row_grammar_time_defaults_rejects_empty_oob_and_non_finite_time() {
        let empty_ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let err = time_defaults(empty_ms.main_table(), 0).unwrap_err();
        assert!(err.to_string().contains("no rows"), "{err}");

        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        ms.main_table_mut()
            .add_row(row_from_defs(
                schema::main_table::REQUIRED_COLUMNS,
                &[("TIME", f(f64::NAN))],
            ))
            .unwrap();
        let oob = time_defaults(ms.main_table(), 5).unwrap_err();
        assert!(oob.to_string().contains("outside MAIN table"), "{oob}");
        let nan_err = time_defaults(ms.main_table(), 0).unwrap_err();
        assert!(nan_err.to_string().contains("finite"), "{nan_err}");
    }

    #[test]
    fn to_taql_skips_blank_strings_and_correlation_trims_quoted_prefixes() {
        let blank = MsSelection {
            field: Some("  ".to_string()),
            scan: Some(String::new()),
            observation: Some(" ".to_string()),
            array: Some(String::new()),
            data_description: Some("  ".to_string()),
            state: Some(String::new()),
            msselect: Some("   ".to_string()),
            ..MsSelection::default()
        };
        assert_eq!(blank.to_taql(), "SELECT *");
        assert_eq!(parse_correlation_selector("' ABS_RR '").unwrap(), vec![5]);
    }
}
