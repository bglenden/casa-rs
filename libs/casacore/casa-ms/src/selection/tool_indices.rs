// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA MSSelection side records for the Python MeasurementSet tool.

use casa_coordinates::StokesType;
use casa_tables::taql::RecordExpressionType;

use super::antenna_expr::AntennaSelectionIndices;
use super::syntax::{row_id_interval, trim_row_id_space};
use super::{
    CompiledMsSelection, MsSelection, RowGrammar, SelectionWork, default_selection_budget,
    rows_per_block_for_budget,
};
use crate::{MeasurementSet, MsError, MsResult};

/// The table identifiers and channel ranges recorded while parsing a CASA MS
/// selection. These are the clause results, independently of the rows selected
/// by applying the complete predicate.
#[derive(Default)]
pub struct MsSelectionIndices {
    /// FIELD IDs, in the FIELD selector's canonical order.
    pub field: Vec<i32>,
    /// SCAN_NUMBERs from ranges and comparisons, then individual IDs.
    /// Both groups preserve request order and repeats.
    pub scan: Vec<i32>,
    /// The requested identifiers present in OBSERVATION.
    pub observation: Vec<i32>,
    /// STATE IDs resolved from the intent.
    pub state: Vec<i32>,
    /// First-side antenna identifiers, signed for negated terms.
    pub antenna1: Vec<i32>,
    /// Second-side antenna identifiers, signed for negated pairs.
    pub antenna2: Vec<i32>,
    /// Baselines in the order the antenna grammar produced them. A supplied
    /// antenna clause has two columns even when it names no pairs.
    pub baselines: Option<Vec<[i32; 2]>>,
    /// Spectral window identifiers in the order the SPW grammar emits.
    pub spw: Vec<i32>,
    /// Inclusive `[window, first channel, last channel, stride]` ranges.
    pub channel: Vec<[i32; 4]>,
    /// DATA_DESCRIPTION IDs matching the SPW clause.
    pub spwdd: Vec<i32>,
    /// DATA_DESCRIPTION IDs matching the polarization clause.
    pub poldd: Vec<i32>,
}

impl MsSelectionIndices {
    /// Resolve the data descriptions accepted by both applicable clauses.
    pub fn descriptions(&self) -> Vec<i32> {
        match (self.spwdd.is_empty(), self.poldd.is_empty()) {
            (_, true) => self.spwdd.clone(),
            (true, _) => self.poldd.clone(),
            _ => {
                let mut ids = self
                    .poldd
                    .iter()
                    .copied()
                    .filter(|id| self.spwdd.contains(id))
                    .collect::<Vec<_>>();
                ids.sort_unstable();
                ids.dedup();
                ids
            }
        }
    }
}

/// The compiled row predicate of a MeasurementSet tool selection.
pub struct ParsedMsToolSelection {
    compiled: CompiledMsSelection,
    rows_per_block: usize,
    taql_is_row_predicate: bool,
    constant_taql: Option<bool>,
    correlations: Vec<ToolCorrelationSelection>,
}

/// Stored visibility correlations accepted by a CASA polarization clause.
pub struct ToolCorrelationSelection {
    /// DATA_DESCRIPTION row to which this projection applies.
    pub description_id: i32,
    /// Indices in the stored correlation axis, in requested order.
    pub indices: Vec<usize>,
    /// The CASA types in the projected correlation axis.
    pub types: Vec<StokesType>,
}

impl ParsedMsToolSelection {
    /// Whether an expression constrains the rows of the supplied view.
    pub fn has_row_expression(&self) -> bool {
        !self.compiled.where_clauses().is_empty()
    }

    /// A true predicate independent of rows retains the existing live or
    /// saved view because it has no additional row restriction.
    pub fn preserves_current_view(&self) -> bool {
        self.constant_taql == Some(true)
    }

    /// Take the in-row correlation projections from this selection.
    pub fn into_correlations(self) -> Vec<ToolCorrelationSelection> {
        self.correlations
    }

    /// Apply the predicate and return matching indices in the supplied view.
    ///
    /// # Errors
    /// A selection column or predicate cannot be evaluated.
    pub fn select_rows(&self, ms: &MeasurementSet) -> MsResult<Vec<usize>> {
        if !self.taql_is_row_predicate {
            return Err(MsError::InvalidInput(
                "TaQL row predicate is not a Boolean scalar".into(),
            ));
        }
        if let Some(include) = self.constant_taql {
            return Ok(if include {
                (0..ms.row_count()).collect()
            } else {
                Vec::new()
            });
        }
        self.compiled.clone().apply_internal(
            ms,
            Some(self.rows_per_block),
            false,
            SelectionWork::default(),
        )
    }
}

impl MeasurementSet {
    /// Select rows whose stored TIME is a member of the supplied second values.
    /// The public `ms.select` record uses exact comparisons for its `times` field.
    ///
    /// # Errors
    /// Returns an error when the MAIN TIME column cannot be read as doubles.
    pub fn select_ms_tool_times(&self, mut times: Vec<f64>) -> MsResult<Vec<usize>> {
        times.retain(|value| !value.is_nan());
        if times.is_empty() {
            return Ok(Vec::new());
        }
        times.sort_unstable_by(f64::total_cmp);
        let rows_per_block = rows_per_block_for_budget(default_selection_budget()?)
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        let table = self.main_table();
        let mut selected = Vec::new();
        for start in (0..table.row_count()).step_by(rows_per_block) {
            let end = start.saturating_add(rows_per_block).min(table.row_count());
            let rows = (start..end).collect::<Vec<_>>();
            let values = super::columns::load_f64_column(table, "TIME", &rows)?;
            selected.extend(rows.into_iter().zip(values).filter_map(|(row, time)| {
                let inside = !time.is_nan()
                    && times
                        .binary_search_by(|value| {
                            value.partial_cmp(&time).expect("NaN times were removed")
                        })
                        .is_ok();
                inside.then_some(row)
            }));
        }
        Ok(selected)
    }

    /// Compile one CASA MS tool selection and update its auxiliary lists.
    /// An omitted antenna, field, window, or polarization clause retains
    /// its previous list. The compiled predicate describes only this request.
    ///
    /// # Errors
    /// A supplied selector cannot be parsed or names invalid metadata.
    pub fn parse_ms_tool_selection(
        &self,
        request: &MsSelection,
        indices: &mut MsSelectionIndices,
    ) -> MsResult<ParsedMsToolSelection> {
        let budget = default_selection_budget()?;
        let rows_per_block = rows_per_block_for_budget(budget)
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        indices.update_antenna_field_and_spw(self, request)?;
        indices.scan.clear();
        if let Some(text) = nonempty(request.scan.as_deref()) {
            indices.scan = scan_indices(text, rows_per_block)?;
        }
        let mut rows = request.clone();
        rows.correlation = None;
        let mut correlations = Vec::new();
        if let Some(text) = nonempty(request.correlation.as_deref()) {
            correlations = polarization_projections(self, text)?;
            indices.poldd = correlations
                .iter()
                .map(|plan| plan.description_id)
                .collect();
        }
        // The side record retains earlier clauses. Only this call's
        // polarization projection can restrict the current row predicate.
        let polarization_ddids: &[i32] = if correlations.is_empty() {
            &[]
        } else {
            &indices.poldd
        };
        let taql = rows.msselect.take();
        let has_selectors = has_nonempty_selector(&rows) || !polarization_ddids.is_empty();
        let (taql_type, constant_taql) =
            if let Some(text) = nonempty(taql.as_deref().map(str::trim)) {
                super::taql_selection::validate_predicate(
                    self,
                    &format!("SELECT * WHERE ({text}\n)"),
                    Some(rows_per_block),
                )?
            } else {
                (RecordExpressionType::PossibleRowPredicate, None)
            };
        let taql_is_row_predicate = taql_type == RecordExpressionType::PossibleRowPredicate;
        if (taql_type == RecordExpressionType::NonBoolean && has_selectors)
            || (!taql_is_row_predicate && nonempty(rows.timerange.as_deref()).is_some())
        {
            return Err(MsError::InvalidInput(
                "TaQL expression cannot be combined with the other row selectors".into(),
            ));
        }
        let constant_taql = if has_selectors { None } else { constant_taql };
        rows.msselect = taql;
        let compiled = rows.compile_with_work(
            self,
            RowGrammar::Transform,
            Some(rows_per_block),
            SelectionWork::default(),
            polarization_ddids,
        )?;
        indices.state = state_indices(compiled.state_ranges.as_deref(), rows_per_block)?;
        indices.observation.clear();
        if let Some(text) = nonempty(request.observation.as_deref()) {
            indices.observation = observation_indices(text, self.observation()?.row_count())?;
        }
        Ok(ParsedMsToolSelection {
            compiled,
            rows_per_block,
            taql_is_row_predicate,
            constant_taql,
            correlations,
        })
    }
}

impl MsSelectionIndices {
    fn update_antenna_field_and_spw(
        &mut self,
        ms: &MeasurementSet,
        request: &MsSelection,
    ) -> MsResult<()> {
        if let Some(text) = nonempty(request.antenna.as_deref()) {
            self.antenna1.clear();
            self.antenna2.clear();
            self.baselines = Some(Vec::new());
            let AntennaSelectionIndices {
                first,
                second,
                baselines,
            } = ms.antenna_selection_indices(text)?;
            self.antenna1 = first;
            self.antenna2 = second;
            self.baselines = Some(baselines);
        }
        if let Some(text) = nonempty(request.field.as_deref()) {
            self.field.clear();
            self.field = ms.resolve_field_selector(text)?;
            if self.field.is_empty() {
                return Err(MsError::InvalidInput(format!(
                    "field selector {text:?} did not match any existing fields"
                )));
            }
        }
        if let Some(text) = nonempty(request.spw.as_deref()) {
            self.spw.clear();
            self.spwdd.clear();
            self.channel.clear();
            let spw = ms.resolve_spw_selector(text)?;
            self.spw = spw.spw_ids().iter().map(|&value| value as i32).collect();
            self.spwdd = spw
                .data_description_ids()
                .iter()
                .map(|&value| value as i32)
                .collect();
            self.channel = spw
                .channel_list()
                .iter()
                .map(|row| [row.spw_id as i32, row.start, row.stop, row.step.max(1)])
                .collect();
        }
        Ok(())
    }
}

fn nonempty(text: Option<&str>) -> Option<&str> {
    text.filter(|text| !text.is_empty())
}

fn has_nonempty_selector(selection: &MsSelection) -> bool {
    [
        selection.field.as_deref(),
        selection.spw.as_deref(),
        selection.timerange.as_deref(),
        selection.uvrange.as_deref(),
        selection.antenna.as_deref(),
        selection.scan.as_deref(),
        selection.correlation.as_deref(),
        selection.array.as_deref(),
        selection.observation.as_deref(),
        selection.intent.as_deref(),
        selection.feed.as_deref(),
        selection.data_description.as_deref(),
        selection.state.as_deref(),
        selection.msselect.as_deref(),
    ]
    .into_iter()
    .any(|value| nonempty(value).is_some())
}

fn state_indices(ranges: Option<&[(i32, i32)]>, max_ids: usize) -> MsResult<Vec<i32>> {
    let Some(ranges) = ranges else {
        return Ok(Vec::new());
    };
    let mut remaining = max_ids;
    let mut total = 0usize;
    for &(first, last) in ranges {
        if first > last {
            continue;
        }
        let count = usize::try_from(i64::from(last) - i64::from(first) + 1)
            .map_err(|_| MsError::InvalidInput("state index list is too large".into()))?;
        remaining = remaining.checked_sub(count).ok_or_else(|| {
            MsError::InvalidInput("state index list exceeds the selection memory budget".into())
        })?;
        total += count;
    }
    let mut ids = Vec::with_capacity(total);
    for &(first, last) in ranges {
        if first <= last {
            ids.extend(first..=last);
        }
    }
    Ok(ids)
}

/// CASA's auxiliary SCAN_NUMBER list uses a 1000-scan bound for an
/// open-ended greater-than expression. The row predicate stays unbounded.
const CASA_MAX_SCAN: i64 = 1000;

fn scan_indices(text: &str, max_ids: usize) -> MsResult<Vec<i32>> {
    // MSScanParse::accumulateIDs appends ranges immediately, but the grammar
    // appends individual IDs together at the end of the statement.
    let mut values = Vec::new();
    let mut singles = Vec::new();
    let mut remaining = max_ids;
    for item in text.split(',').map(trim_row_id_space) {
        let (first, last) = selector_interval(item, "scan")?;
        let first = first.max(0);
        let last = if item.starts_with('>') && !item.contains('&') {
            CASA_MAX_SCAN + i64::from(!item.starts_with(">="))
        } else {
            last
        };
        if first > last {
            continue;
        }
        let count = usize::try_from(last - first + 1)
            .map_err(|_| MsError::InvalidInput("scan index list is too large".into()))?;
        remaining = remaining.checked_sub(count).ok_or_else(|| {
            MsError::InvalidInput("scan index list exceeds the selection memory budget".into())
        })?;
        if first == last && !item.starts_with(['<', '>']) {
            singles.push(first as i32);
        } else {
            values.extend((first..=last).map(|value| value as i32));
        }
    }
    if values.is_empty() {
        return Ok(singles);
    }
    values.extend(singles);
    Ok(values)
}

fn observation_indices(text: &str, table_rows: usize) -> MsResult<Vec<i32>> {
    let intervals = text
        .split(',')
        .map(trim_row_id_space)
        .map(|item| selector_interval(item, "observation"))
        .collect::<MsResult<Vec<_>>>()?;
    Ok((0..table_rows)
        .filter(|&row| {
            intervals
                .iter()
                .any(|&(first, last)| (first..=last).contains(&(row as i64)))
        })
        .map(|row| row as i32)
        .collect())
}

fn selector_interval(text: &str, label: &str) -> MsResult<(i64, i64)> {
    row_id_interval(text)
        .ok_or_else(|| MsError::InvalidInput(format!("invalid {label} selector term {text:?}")))
}

/// CASA's polarization parser accepts semicolon-separated correlation terms.
/// A term may name its own spectral windows before the colon.
fn polarization_projections(
    ms: &MeasurementSet,
    text: &str,
) -> MsResult<Vec<ToolCorrelationSelection>> {
    let data = ms.data_description()?;
    let polarization = ms.polarization()?;
    let mut result = Vec::new();
    let descriptions = (0..data.row_count())
        .filter_map(|row| match data.flag_row(row) {
            Ok(true) => None,
            Ok(false) => Some(Ok(row)),
            Err(error) => Some(Err(error)),
        })
        .map(|row| {
            let row = row?;
            Ok((
                row,
                data.spectral_window_id(row)?,
                data.polarization_id(row)?,
            ))
        })
        .collect::<MsResult<Vec<_>>>()?;
    for term in text
        .split(';')
        .map(str::trim)
        .filter(|term| !term.is_empty())
    {
        let (window, correlation) = match term.split_once(':') {
            None => ("*", term),
            Some((window, correlation)) => {
                let window = window.trim();
                let correlation = correlation.trim();
                if correlation.is_empty() || correlation.contains(':') {
                    return Err(MsError::InvalidInput(format!(
                        "invalid polarization term {term:?}"
                    )));
                }
                (if window.is_empty() { "*" } else { window }, correlation)
            }
        };
        let codes = correlation
            .split(',')
            .map(str::trim)
            .filter(|code| !code.is_empty())
            .map(|code| {
                StokesType::from_name(code)
                    .filter(|stokes| *stokes != StokesType::Undefined)
                    .ok_or_else(|| MsError::NoPolarizationMatch(correlation.into()))
            })
            .collect::<MsResult<Vec<_>>>()?;
        if codes.is_empty() {
            return Err(MsError::InvalidInput(
                "polarization selector was empty".into(),
            ));
        }
        let spectral_windows = ms.resolve_spw_selector(window)?;
        let mut matches = Vec::new();
        for pol_id in 0..polarization.row_count() {
            let available = polarization.corr_type(pol_id)?;
            let Some(positions) = codes
                .iter()
                .map(|code| available.iter().position(|value| *value == code.code()))
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            for &window in spectral_windows.spw_ids() {
                for &(row, _, _) in descriptions
                    .iter()
                    .filter(|&&(_, spw, pol)| spw == window as i32 && pol == pol_id as i32)
                {
                    matches.push((row as i32, positions.clone()));
                }
            }
        }
        if matches.is_empty() {
            return Err(MsError::NoPolarizationMatch(correlation.into()));
        }
        for (description_id, positions) in matches {
            append_correlations(&mut result, description_id, positions, &codes);
        }
    }
    if result.is_empty() {
        return Err(MsError::InvalidInput(
            "polarization selector was empty".into(),
        ));
    }
    Ok(result)
}

fn append_correlations(
    projections: &mut Vec<ToolCorrelationSelection>,
    description_id: i32,
    positions: Vec<usize>,
    codes: &[StokesType],
) {
    let index = projections
        .iter()
        .position(|plan| plan.description_id == description_id)
        .unwrap_or_else(|| {
            projections.push(ToolCorrelationSelection {
                description_id,
                indices: Vec::new(),
                types: Vec::new(),
            });
            projections.len() - 1
        });
    let plan = &mut projections[index];
    for (position, &code) in positions.into_iter().zip(codes) {
        if !plan.indices.contains(&position) {
            plan.indices.push(position);
            plan.types.push(code);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::schema::{self, SubtableId};
    use crate::subtable_rows::{f, f64_array, i, i32_array, row_from_defs};

    fn polarization_ms_with_duplicate_ddid() -> MeasurementSet {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        ms.subtable_mut(SubtableId::SpectralWindow)
            .unwrap()
            .add_row(row_from_defs(
                schema::spectral_window::REQUIRED_COLUMNS,
                &[
                    ("NUM_CHAN", i(4)),
                    (
                        "CHAN_FREQ",
                        f64_array(&[1.4e9, 1.401e9, 1.402e9, 1.403e9], vec![4]),
                    ),
                    ("CHAN_WIDTH", f64_array(&[1.0e6; 4], vec![4])),
                    ("REF_FREQUENCY", f(1.4e9)),
                    ("TOTAL_BANDWIDTH", f(4.0e6)),
                ],
            ))
            .unwrap();
        ms.subtable_mut(SubtableId::Polarization)
            .unwrap()
            .add_row(row_from_defs(
                schema::polarization::REQUIRED_COLUMNS,
                &[
                    ("NUM_CORR", i(2)),
                    ("CORR_TYPE", i32_array(&[9, 12], vec![2])),
                ],
            ))
            .unwrap();
        for _ in 0..2 {
            ms.subtable_mut(SubtableId::DataDescription)
                .unwrap()
                .add_row(row_from_defs(
                    schema::data_description::REQUIRED_COLUMNS,
                    &[("SPECTRAL_WINDOW_ID", i(0)), ("POLARIZATION_ID", i(0))],
                ))
                .unwrap();
        }
        for ddid in [0, 1] {
            ms.main_table_mut()
                .add_row(row_from_defs(
                    schema::main_table::REQUIRED_COLUMNS,
                    &[("DATA_DESC_ID", i(ddid))],
                ))
                .unwrap();
        }
        ms
    }

    #[test]
    fn state_range_expansion_respects_memory_budget() {
        let ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let request = MsSelection {
            state: Some("0~2147483647".into()),
            ..MsSelection::default()
        };
        let mut indices = MsSelectionIndices::default();
        let err = ms
            .parse_ms_tool_selection(&request, &mut indices)
            .err()
            .expect("unbounded state range must fail budget check instead of OOM");
        assert!(err.to_string().contains("memory budget"), "{err}");
    }

    #[test]
    fn polarization_retains_duplicate_ddids_and_rejects_malformed_terms() {
        let ms = polarization_ms_with_duplicate_ddid();
        let mut indices = MsSelectionIndices::default();
        let parsed = ms
            .parse_ms_tool_selection(
                &MsSelection {
                    correlation: Some("0:XX".into()),
                    ..MsSelection::default()
                },
                &mut indices,
            )
            .unwrap();
        assert_eq!(indices.poldd, vec![0, 1]);
        assert_eq!(parsed.select_rows(&ms).unwrap(), vec![0, 1]);

        for invalid in [";", " ; ", "0:", "0::XX", "0:XX:", ":"] {
            assert!(
                ms.parse_ms_tool_selection(
                    &MsSelection {
                        correlation: Some(invalid.into()),
                        ..MsSelection::default()
                    },
                    &mut indices,
                )
                .is_err(),
                "{invalid} must be rejected"
            );
        }
    }

    #[test]
    fn empty_string_fields_do_not_break_constant_taql_or_comment_wrapping() {
        let ms = polarization_ms_with_duplicate_ddid();
        let mut indices = MsSelectionIndices::default();
        let request = MsSelection {
            field: Some(String::new()),
            timerange: Some(String::new()),
            msselect: Some("True # trailing comment".into()),
            ..MsSelection::default()
        };
        let parsed = ms.parse_ms_tool_selection(&request, &mut indices).unwrap();
        assert!(parsed.preserves_current_view());
    }

    #[test]
    fn failed_spw_clears_stale_spwdd_and_channel_indices() {
        let ms = polarization_ms_with_duplicate_ddid();
        let mut indices = MsSelectionIndices::default();
        ms.parse_ms_tool_selection(
            &MsSelection {
                spw: Some("0:1~2".into()),
                ..MsSelection::default()
            },
            &mut indices,
        )
        .unwrap();
        assert_eq!(indices.spw, vec![0, 0]);
        assert_eq!(indices.spwdd, vec![0, 1]);
        assert!(!indices.channel.is_empty());

        assert!(
            ms.parse_ms_tool_selection(
                &MsSelection {
                    spw: Some("99".into()),
                    ..MsSelection::default()
                },
                &mut indices,
            )
            .is_err()
        );
        assert!(indices.spw.is_empty());
        assert!(indices.spwdd.is_empty());
        assert!(indices.channel.is_empty());
    }
}
