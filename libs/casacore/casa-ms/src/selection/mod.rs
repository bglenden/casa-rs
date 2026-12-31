// SPDX-License-Identifier: LGPL-3.0-or-later
//! Canonical MeasurementSet selection intent and resolved row-block planning.
//!
//! [`MsSelection`] lets callers build up selection criteria (field, spectral
//! window, antenna, time range, scan, observation, array). A
//! [`MeasurementSet`] resolves that intent into bounded physical row blocks.
//!
//! # Example
//!
//! ```rust
//! use casa_ms::selection::MsSelection;
//!
//! let sel = MsSelection::new()
//!     .field(&[0, 1])
//!     .spw(&[0])
//!     .state(&[0])
//!     .scan(&[1, 2, 3]);
//! assert!(sel.to_taql().contains("FIELD_ID"));
//! ```
//!
//! Cf. C++ `MSSelection`.

use crate::error::{MsError, MsResult};
use crate::ms::MeasurementSet;
use crate::selection::syntax::ChannelSelection;
#[cfg(test)]
use casa_core::ArrayValue;
use casa_core::cancellation::Cancellation;
use casa_tables::Table;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::time::Instant;
use thiserror::Error;

/// Check the MS directory permissions requested by a selection without
/// opening its tables or creating any files.
///
/// # Errors
/// Returns an error message when `path` does not exist as a directory, is not
/// readable, or (when `write` is true) is not writable.
pub fn check_directory_access(path: &std::path::Path, write: bool) -> Result<(), String> {
    let name = path.display();
    if !path.is_dir() {
        return Err(format!("MS does not exist : {name}"));
    }
    if path.read_dir().is_err() {
        return Err(format!("MS {name} is not readable."));
    }
    if write && casa_tables::publication::check_write_access(path).is_err() {
        return Err(format!("MS {name} is not writable."));
    }
    Ok(())
}

pub mod antenna_expr;
pub(crate) mod array_expr;
pub(crate) mod columns;
pub use columns::load_uvw_column;
use columns::{SelectedRowColumns, load_f64_column, load_field_ids, load_i32_column};
mod edit;
mod feed_expr;
mod field_syntax;
mod intent;
pub mod parser;
mod row_grammar;
pub use row_grammar::first_unflagged_time_row;
pub use row_grammar::flagdata_c_string;
pub use row_grammar::flagdata_channel_ranges;
#[cfg(unix)]
pub(crate) use row_grammar::flagdata_lexer_prefix;
pub mod spw_expr;
pub mod syntax;
mod taql_geometry;
pub mod taql_selection;
pub mod time_expr;
mod tool_indices;
mod uv_expr;
pub use uv_expr::UvDistanceSelection;

pub use antenna_expr::{
    AntennaRow, BaselineSelection, resolve_antenna_lists, resolve_antenna_selector,
};
pub use edit::{MsSelectorEditContext, MsSelectorKind, validate_ms_selector_edit};
pub(crate) use field_syntax::resolve_field_selector_from_table;
pub use parser::{FieldSelectorRow, field_selector_workspace_bytes, resolve_field_selector_rows};
pub use spw_expr::{
    ChannelFrequencyRange, ChannelRange, DataDescriptionRow, SpectralWindowRow, SpwSelection,
    resolve_spw_selector,
};
pub use time_expr::{
    LogicalRowFilter, TimeCondition, TimeDefaults, TimeListEntry, TimeSelection, TimeSelector,
    TimeSelectorDefaults, TimeTerm, msselection_first_logical_row, resolve_time_selector,
};
pub use tool_indices::{MsSelectionIndices, ParsedMsToolSelection, ToolCorrelationSelection};

mod row_planning;
mod structured;

pub use row_planning::resolve_selected_row_facts;
pub use row_planning::system_physical_memory_bytes;
use row_planning::*;
pub use structured::MsRowSelectionCache;
use structured::*;

#[derive(Clone, Copy, PartialEq, Eq)]
/// Select the CASA row-selection grammar and task-specific time defaults.
pub enum RowGrammar {
    /// Use the native typed row-selection rules.
    Standard,
    /// Use the public CASA MSSelection grammar.
    Casa,
    /// Use the transform task’s row-selection conventions.
    Transform,
    /// Use flag-agent selection and its reference integration.
    FlagData {
        /// MAIN row supplying default date and time components in the agent grammar.
        agent_time_default_row: Option<usize>,
    },
}

/// Builder for MS row selection criteria.
///
/// Each method adds a constraint. Constraints are ANDed together when
/// converted to TaQL. Call [`to_taql`](MsSelection::to_taql) for diagnostics
/// or [`MeasurementSet::resolve_selection`] for physical execution.
///
/// Cf. C++ `MSSelection`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MsSelection {
    /// Enable the structured selectors below.
    pub selectdata: bool,
    /// FIELD selection expression supplied by a task or application surface.
    pub field: Option<String>,
    /// SPW/channel selection expression supplied by a task or application surface.
    pub spw: Option<String>,
    /// TIMERANGE selection expression supplied by a task or application surface.
    pub timerange: Option<String>,
    /// UVRANGE selection expression supplied by a task or application surface.
    pub uvrange: Option<String>,
    /// ANTENNA/baseline selection expression supplied by a task or application surface.
    pub antenna: Option<String>,
    /// SCAN selection expression supplied by a task or application surface.
    pub scan: Option<String>,
    /// CORRELATION selection expression supplied by a task or application surface.
    pub correlation: Option<String>,
    /// ARRAY selection expression supplied by a task or application surface.
    pub array: Option<String>,
    /// OBSERVATION selection expression supplied by a task or application surface.
    pub observation: Option<String>,
    /// INTENT selection expression supplied by a task or application surface.
    pub intent: Option<String>,
    /// FEED selection expression supplied by a task or application surface.
    pub feed: Option<String>,
    /// Explicit `DATA_DESC_ID` selection used by physical visibility consumers.
    pub data_description: Option<String>,
    /// Explicit `STATE_ID` selection used by physical visibility consumers.
    pub state: Option<String>,
    /// Raw TaQL/MSSelection expression supplied by a task or application surface.
    pub msselect: Option<String>,
}

impl Default for MsSelection {
    fn default() -> Self {
        Self {
            selectdata: true,
            field: None,
            spw: None,
            timerange: None,
            uvrange: None,
            antenna: None,
            scan: None,
            correlation: None,
            array: None,
            observation: None,
            intent: None,
            feed: None,
            data_description: None,
            state: None,
            msselect: None,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct CompiledMsSelection {
    pub(crate) field_ids: Option<Vec<i32>>,
    spw_ranges: Vec<syntax::SpwRange>,
    spw_channel_selections: BTreeMap<i32, ChannelSelection>,
    spw_data_desc_ids: Option<Vec<i32>>,
    data_desc_ranges: Option<Vec<(i32, i32)>>,
    antenna_ids: Vec<i32>,
    baselines: Vec<(i32, i32)>,
    // Keep repeated names as sorted sets instead of expanding their Cartesian product.
    baseline_groups: Vec<(Vec<i32>, Vec<i32>)>,
    casa_baseline: Option<BaselineSelection>,
    time_range: Option<(f64, f64)>,
    casa_time: Option<TimeSelection>,
    casa_scan_ranges: Option<Vec<(i32, i32)>>,
    state_ranges: Option<Vec<(i32, i32)>>,
    casa_observation_ranges: Option<Vec<(i32, i32)>>,
    casa_array_ranges: Option<Vec<(i32, i32)>>,
    casa_feed: Option<feed_expr::FeedSelection>,
    casa_uv: Option<uv_expr::UvDistanceSelection>,
    uv_ranges: Vec<UvSelectionRange>,
    uv_taql_exprs: Vec<String>,
    taql_exprs: Vec<String>,
    casa_taql_exprs: Vec<String>,
    correlation_types: Vec<i32>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum UvBoundOp {
    Greater,
    GreaterEqual,
    Less,
    LessEqual,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct UvBound {
    pub(crate) value: f64,
    pub(crate) op: UvBoundOp,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum UvUnit {
    Meters(f64),
    Lambda(f64),
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct UvSelectionRange {
    pub(crate) lower: Option<UvBound>,
    pub(crate) upper: Option<UvBound>,
    pub(crate) unit: UvUnit,
}

/// One bound of a [`UvDistanceInterval`]: its value, scaled to metres or
/// wavelengths, and whether the interval holds it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct UvDistanceLimit {
    /// The bound's value.
    pub value: f64,
    /// Whether a distance equal to the bound is selected.
    pub inclusive: bool,
}

/// One interval of a CASA `uvrange` selector, as its syntax states it:
/// each bound, if stated, in metres or (when `wavelengths`) in wavelengths.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct UvDistanceInterval {
    /// The lower bound.
    pub lower: Option<UvDistanceLimit>,
    /// The upper bound.
    pub upper: Option<UvDistanceLimit>,
    /// Whether the bounds are in wavelengths, not metres.
    pub wavelengths: bool,
}

/// The intervals of the CASA `uvrange` selector `text`, unit prefixes
/// applied (`klambda`, `km`, …).
///
/// # Errors
///
/// [`MsError::InvalidInput`] for text that is not `uvrange` syntax or whose
/// scaled bounds overflow finite `f64`.
pub fn parse_uv_distance_intervals(text: &str) -> MsResult<Vec<UvDistanceInterval>> {
    let ranges = parser::parse_uvrange_selector(text).map_err(|error| match error {
        MsError::InvalidInput(_) => error,
        other => MsError::InvalidInput(other.to_string()),
    })?;
    ranges
        .into_iter()
        .map(|range| {
            let (scale, wavelengths) = match range.unit {
                UvUnit::Meters(scale) => (scale, false),
                UvUnit::Lambda(scale) => (scale, true),
            };
            let limit = |bound: UvBound| -> MsResult<UvDistanceLimit> {
                let value = bound.value * scale;
                if !value.is_finite() {
                    return Err(MsError::InvalidInput(format!(
                        "uvrange selector {text:?} overflows finite distance bounds"
                    )));
                }
                Ok(UvDistanceLimit {
                    value,
                    inclusive: matches!(bound.op, UvBoundOp::GreaterEqual | UvBoundOp::LessEqual),
                })
            };
            Ok(UvDistanceInterval {
                lower: range.lower.map(limit).transpose()?,
                upper: range.upper.map(limit).transpose()?,
                wavelengths,
            })
        })
        .collect()
}

/// Explicit resource inputs for deterministic selected-row block planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MsSelectionIoBudget {
    /// Total bytes available to all simultaneously live row blocks.
    pub available_bytes: usize,
    /// Maximum number of row blocks simultaneously owned by the operation.
    pub maximum_live_blocks: usize,
    /// Exact projected bytes retained for one selected row.
    pub requested_bytes_per_row: usize,
    /// Optional storage tile or bucket row span used for alignment.
    pub storage_alignment_rows: Option<usize>,
}

impl MsSelectionIoBudget {
    /// Build an explicit read budget from a conservative share of physical memory.
    ///
    /// This is a resource-policy source, not a row-count fallback: physical row
    /// counts still come exclusively from the requested per-row byte shape.
    ///
    /// # Errors
    /// Returns [`MsSelectionError::InvalidBudget`] when host physical memory
    /// cannot be queried.
    pub fn from_system_memory(
        maximum_live_blocks: usize,
        requested_bytes_per_row: usize,
        storage_alignment_rows: Option<usize>,
    ) -> Result<Self, MsSelectionError> {
        let physical_bytes = system_physical_memory_bytes().ok_or_else(|| {
            MsSelectionError::InvalidBudget(
                "physical memory is unavailable; supply an explicit I/O budget".to_string(),
            )
        })?;
        let available_bytes = physical_bytes / 8;
        Ok(Self {
            available_bytes,
            maximum_live_blocks,
            requested_bytes_per_row,
            storage_alignment_rows,
        })
    }
}

/// Pure checked plan for a bounded row scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MsReadPlan {
    /// Total rows in the workload.
    pub row_count: usize,
    /// Rows in each full physical block.
    pub rows_per_block: usize,
    /// Bytes retained by each full block.
    pub bytes_per_block: usize,
    /// Maximum simultaneously live blocks used to derive the plan.
    pub maximum_live_blocks: usize,
}

impl MsReadPlan {
    /// Derive a row scan from workload geometry and an explicit resource budget.
    ///
    /// # Errors
    /// Returns [`MsSelectionError`] when `io` is invalid, cannot hold one row
    /// per live block, or overflows byte accounting.
    pub fn new(row_count: usize, io: MsSelectionIoBudget) -> Result<Self, MsSelectionError> {
        validate_io_budget(io)?;
        if row_count == 0 {
            return Ok(Self {
                row_count,
                rows_per_block: 0,
                bytes_per_block: 0,
                maximum_live_blocks: io.maximum_live_blocks,
            });
        }
        let rows_per_block = rows_per_block_for_budget(io)?.min(row_count);
        let bytes_per_block = rows_per_block
            .checked_mul(io.requested_bytes_per_row)
            .ok_or(MsSelectionError::ByteOverflow)?;
        Ok(Self {
            row_count,
            rows_per_block,
            bytes_per_block,
            maximum_live_blocks: io.maximum_live_blocks,
        })
    }
}

/// One immutable selected-row block in MeasurementSet row order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MsSelectionRowBlock {
    /// First selected-row slot represented by this block.
    pub selected_row_start: usize,
    /// Number of selected-row slots represented by this block.
    pub selected_row_count: usize,
    /// Planned resident bytes for this block.
    pub planned_bytes: usize,
}

/// Canonically resolved physical facts for one selected MAIN row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResolvedMsSelectionRow {
    /// Physical MAIN-table row index.
    pub row_index: usize,
    /// Resolved `FIELD_ID`.
    pub field_id: i32,
    /// Resolved `DATA_DESC_ID`.
    pub data_desc_id: i32,
    /// Spectral-window id resolved through `DATA_DESCRIPTION`.
    pub spectral_window_id: i32,
    /// Polarization id resolved through `DATA_DESCRIPTION`.
    pub polarization_id: i32,
    /// Resolved `ANTENNA1`.
    pub antenna1_id: i32,
    /// Resolved `ANTENNA2`.
    pub antenna2_id: i32,
    /// Resolved row-level flag.
    pub flag_row: bool,
    /// Resolved MAIN-table time in MJD seconds.
    pub time_mjd_seconds: f64,
}

/// Canonically resolved MeasurementSet selection and physical read plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResolvedMsSelection {
    /// Original application-level intent retained for diagnostics and provenance.
    pub request: MsSelection,
    /// Selected physical MAIN-table rows and resolved facts in deterministic order.
    pub selected_rows: Vec<ResolvedMsSelectionRow>,
    /// Bounded physical row blocks derived from the explicit I/O budget.
    pub row_blocks: Vec<MsSelectionRowBlock>,
    /// Retained per-SPW channel selections for array-cell consumers.
    pub channel_selections: BTreeMap<i32, ChannelSelection>,
    /// Requested Stokes/correlation codes in canonical integer form.
    pub correlation_types: Vec<i32>,
    /// Canonical physical predicate used to obtain the selected MAIN rows.
    pub taql_predicate: String,
    /// Exact projected bytes retained per selected row.
    pub requested_bytes_per_row: usize,
}

impl ResolvedMsSelection {
    /// Return the physical row indices without allocating a second row list.
    pub fn row_indices(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.selected_rows.iter().map(|row| row.row_index)
    }

    /// Borrow the resolved rows represented by one planned block.
    ///
    /// # Errors
    /// Returns [`MsSelectionError::ByteOverflow`] if the block span overflows
    /// `usize`, or [`MsSelectionError::InvalidBudget`] if it lies outside
    /// `selected_rows`.
    pub fn rows_for_block(
        &self,
        block: &MsSelectionRowBlock,
    ) -> Result<&[ResolvedMsSelectionRow], MsSelectionError> {
        let end = block
            .selected_row_start
            .checked_add(block.selected_row_count)
            .ok_or(MsSelectionError::ByteOverflow)?;
        self.selected_rows
            .get(block.selected_row_start..end)
            .ok_or_else(|| {
                MsSelectionError::InvalidBudget(
                    "selected-row block lies outside the resolved selection".to_string(),
                )
            })
    }
}

/// Failure while resolving or physically planning a MeasurementSet selection.
#[derive(Debug, Error)]
pub enum MsSelectionError {
    /// Selection syntax, metadata resolution, or table access failed.
    #[error(transparent)]
    Domain(#[from] MsError),
    /// The supplied resource inputs are invalid.
    #[error("invalid MeasurementSet selection I/O budget: {0}")]
    InvalidBudget(String),
    /// One projected row cannot fit in the per-block budget.
    #[error(
        "one selected row requires {requested_bytes_per_row} bytes but the per-block budget is {per_block_budget_bytes} bytes"
    )]
    InsufficientBudget {
        /// Exact projected bytes retained per row.
        requested_bytes_per_row: usize,
        /// Bytes available to one live block.
        per_block_budget_bytes: usize,
    },
    /// Checked byte accounting overflowed.
    #[error("MeasurementSet selection byte accounting overflowed")]
    ByteOverflow,
}

impl MsSelection {
    /// Create an empty selection (selects all rows).
    pub fn new() -> Self {
        Self::default()
    }

    /// Return whether this intent contains any surface-supplied text selector.
    pub fn has_text_selection(&self) -> bool {
        self.field.is_some()
            || self.spw.is_some()
            || self.timerange.is_some()
            || self.uvrange.is_some()
            || self.antenna.is_some()
            || self.scan.is_some()
            || self.correlation.is_some()
            || self.array.is_some()
            || self.observation.is_some()
            || self.intent.is_some()
            || self.feed.is_some()
            || self.data_description.is_some()
            || self.state.is_some()
            || self.msselect.is_some()
    }

    /// Project this canonical intent into the listobs-style operation options.
    pub fn to_summary_options(&self) -> crate::listobs::ListObsOptions {
        crate::listobs::ListObsOptions {
            verbose: true,
            selectdata: self.selectdata,
            field: self.field.clone(),
            spw: self.spw.clone(),
            antenna: self.antenna.clone(),
            scan: self.scan.clone(),
            observation: self.observation.clone(),
            array: self.array.clone(),
            timerange: self.timerange.clone(),
            uvrange: self.uvrange.clone(),
            correlation: self.correlation.clone(),
            intent: self.intent.clone(),
            msselect: self.msselect.clone(),
            feed: self.feed.clone(),
            listunfl: false,
            cachesize_mb: None,
        }
    }

    /// Build a row-selection request carrying only `listobs` selection fields.
    pub fn from_summary_options(options: &crate::listobs::ListObsOptions) -> Self {
        Self {
            selectdata: options.selectdata,
            field: options.field.clone(),
            spw: options.spw.clone(),
            timerange: options.timerange.clone(),
            uvrange: options.uvrange.clone(),
            antenna: options.antenna.clone(),
            scan: options.scan.clone(),
            correlation: options.correlation.clone(),
            array: options.array.clone(),
            observation: options.observation.clone(),
            intent: options.intent.clone(),
            feed: options.feed.clone(),
            data_description: None,
            state: None,
            msselect: options.msselect.clone(),
        }
    }

    pub(crate) fn compile(&self, ms: &MeasurementSet) -> MsResult<CompiledMsSelection> {
        self.compile_with_row_grammar(ms, RowGrammar::Standard, None)
    }

    fn compile_with_row_grammar(
        &self,
        ms: &MeasurementSet,
        grammar: RowGrammar,
        rows_per_block: Option<usize>,
    ) -> MsResult<CompiledMsSelection> {
        self.compile_with_work(ms, grammar, rows_per_block, SelectionWork::default(), &[])
    }

    fn compile_with_work(
        &self,
        ms: &MeasurementSet,
        grammar: RowGrammar,
        rows_per_block: Option<usize>,
        work: SelectionWork<'_>,
        polarization_ddids: &[i32],
    ) -> MsResult<CompiledMsSelection> {
        if !self.selectdata && !self.has_text_selection() && polarization_ddids.is_empty() {
            return Ok(CompiledMsSelection::default());
        }
        if !self.selectdata {
            return Err(MsError::VersionError(
                "selectdata=false cannot be combined with MeasurementSet selectors".to_string(),
            ));
        }
        let mut compiled = CompiledMsSelection::new();
        for (text, label, target) in [
            (
                self.data_description.as_deref(),
                "data-description",
                &mut compiled.data_desc_ranges,
            ),
            (self.state.as_deref(), "state", &mut compiled.state_ranges),
        ] {
            if let Some(text) = text {
                let ranges = syntax::parse_numeric_id_ranges(text, label)?;
                *target = (!ranges.is_empty()).then_some(ranges);
            }
        }
        if !polarization_ddids.is_empty() {
            compiled = compiled.data_description(polarization_ddids);
        }
        parser::selection_from_options(
            ms,
            &self.to_summary_options(),
            compiled,
            grammar,
            rows_per_block,
            work,
        )
    }

    /// Select rows matching the given FIELD_IDs.
    pub fn field(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.field, &int_list(ids));
        self
    }

    /// Select rows whose spectral-window id matches one of `ids`.
    pub fn spw(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.spw, &int_list(ids));
        self
    }

    /// Add a CASA spectral-window and optional channel selector.
    ///
    /// # Errors
    /// Returns [`MsError::VersionError`] if `selector` is empty or malformed.
    pub fn spw_selector(mut self, selector: &str) -> MsResult<Self> {
        syntax::parse_spw_ranges(selector)?;
        append_csv(&mut self.spw, selector);
        Ok(self)
    }

    /// Return all channel ranges for a window in the numeric SPW selector,
    /// in expression order, retaining overlaps between ranges.
    ///
    /// A matching clause without a channel range selects the whole window
    /// and returns `None`. A missing or unparseable selection also returns
    /// `None`.
    pub fn channel_selection_for_spw(&self, spw_id: i32) -> Option<ChannelSelection> {
        let clauses = syntax::parse_spw_ranges(self.spw.as_deref()?).ok()?;
        let mut matching = clauses
            .into_iter()
            .filter(|clause| clause.windows.contains(&spw_id));
        let mut selection = matching.next()?.channels?;
        for clause in matching {
            selection.segments.extend(clause.channels?.segments);
        }
        Some(selection)
    }

    /// Select rows matching the given DATA_DESC_IDs directly.
    pub fn data_description(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.data_description, &int_list(ids));
        self
    }

    /// Select rows where ANTENNA1 or ANTENNA2 matches any of the given IDs.
    pub fn antenna(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.antenna, &int_list(ids));
        self
    }

    /// Select rows involving any named antenna.
    ///
    /// The standard grammar interprets integers as row IDs. Other names
    /// select every exact ANTENNA NAME match, falling back to STATION only
    /// when NAME has no matches. A pair written as `left&&right` matches in
    /// either order, including when multiple antennas share a name.
    pub fn antenna_name(mut self, names: &[&str]) -> Self {
        append_csv(&mut self.antenna, &names.join(","));
        self
    }

    /// Select rows matching specific antenna pairs in either order.
    pub fn baseline(mut self, pairs: &[(i32, i32)]) -> Self {
        let selector = pairs
            .iter()
            .map(|(left, right)| format!("{left}&&{right}"))
            .collect::<Vec<_>>()
            .join(",");
        append_csv(&mut self.antenna, &selector);
        self
    }

    /// Select rows within a TIME range `[start, end]` in MJD seconds.
    pub fn time_range(self, start: f64, end: f64) -> Self {
        self.taql(&format!("TIME>={start} AND TIME<={end}"))
    }

    /// Select rows matching the given SCAN_NUMBERs.
    pub fn scan(mut self, numbers: &[i32]) -> Self {
        append_csv(&mut self.scan, &int_list(numbers));
        self
    }

    /// Select rows matching the given STATE_IDs.
    pub fn state(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.state, &int_list(ids));
        self
    }

    /// Select rows matching the given OBSERVATION_IDs.
    pub fn observation(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.observation, &int_list(ids));
        self
    }

    /// Select rows matching the given ARRAY_IDs.
    pub fn array(mut self, ids: &[i32]) -> Self {
        append_csv(&mut self.array, &int_list(ids));
        self
    }

    /// Add a raw TaQL WHERE expression, ANDed with any existing expression.
    pub fn taql(mut self, expr: &str) -> Self {
        self.msselect = Some(match self.msselect.take() {
            Some(existing) => format!("({existing}) AND ({expr})"),
            None => expr.to_string(),
        });
        self
    }

    /// Render the directly representable numeric/raw portion as TaQL.
    pub fn to_taql(&self) -> String {
        let mut clauses = Vec::new();
        if let Some(field) = self
            .field
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            clauses.push(format!("FIELD_ID IN [{field}]"));
        }
        if let Some(spw) = &self.spw
            && let Ok(clauses_spw) = syntax::parse_spw_ranges(spw)
        {
            clauses.push(syntax::window_predicate(&clauses_spw));
        }
        for (column, text) in [
            ("SCAN_NUMBER", self.scan.as_deref()),
            ("OBSERVATION_ID", self.observation.as_deref()),
            ("ARRAY_ID", self.array.as_deref()),
            ("DATA_DESC_ID", self.data_description.as_deref()),
            ("STATE_ID", self.state.as_deref()),
        ] {
            let Some(text) = text.map(str::trim).filter(|s| !s.is_empty()) else {
                continue;
            };
            if text.contains('~')
                && let Ok(ranges) = syntax::parse_numeric_id_ranges(text, column)
            {
                clauses.push(syntax::id_predicate(column, ranges));
            } else {
                clauses.push(format!("{column} IN [{text}]"));
            }
        }
        if let Some(antenna) = &self.antenna {
            let mut ids = Vec::new();
            let mut baselines = Vec::new();
            for token in antenna.split(',').map(str::trim) {
                if let Some((left, right)) = token.split_once("&&") {
                    baselines.push(baseline_clause(left.trim(), right.trim()));
                } else if token.parse::<i32>().is_ok() {
                    ids.push(token);
                }
            }
            if !ids.is_empty() {
                let ids = ids.join(",");
                clauses.push(format!("(ANTENNA1 IN [{ids}] OR ANTENNA2 IN [{ids}])"));
            }
            if !baselines.is_empty() {
                clauses.push(format!("({})", baselines.join(" OR ")));
            }
        }
        if let Some(msselect) = self
            .msselect
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            clauses.push(format!("({msselect})"));
        }
        if clauses.is_empty() {
            "SELECT *".to_string()
        } else {
            format!("SELECT * WHERE {}", clauses.join(" AND "))
        }
    }
}

/// Resolve MS main-table row indices using the standard grammar and system memory budget.
///
/// # Errors
/// Returns an error if selector parsing, metadata resolution, budget sizing, or
/// table access fails.
pub fn resolve_row_indices_with_system_budget(
    ms: &MeasurementSet,
    request: &MsSelection,
) -> MsResult<Vec<usize>> {
    resolve_row_indices_with_grammar(ms, request, RowGrammar::Standard)
}

/// Resolve MS main-table row indices using CASA selection grammar and system memory budget.
///
/// # Errors
/// Returns the same selection and budget errors as [`resolve_casa_selection_with_system_budget`].
pub fn resolve_casa_row_indices(
    ms: &MeasurementSet,
    request: &MsSelection,
) -> MsResult<Vec<usize>> {
    resolve_casa_selection_with_system_budget(ms, request)
        .map(|selection| selection.row_indices().collect())
}

/// Resolve full MS selection metadata using CASA grammar and system memory budget.
///
/// # Errors
/// Returns an error if selector parsing, metadata resolution, budget sizing, or
/// table access fails.
pub fn resolve_casa_selection_with_system_budget(
    ms: &MeasurementSet,
    request: &MsSelection,
) -> MsResult<ResolvedMsSelection> {
    resolve_selection_with_grammar(ms, request, RowGrammar::Casa, false)
}

/// Resolve CASA row selection with the system budget and retain each channel
/// segment, including whole windows, for ordered iterator projections.
/// Use [`ChannelSelection::indices_with_overlaps`] to expand the result.
///
/// # Errors
/// Returns the same selection and budget errors as [`resolve_casa_selection_with_system_budget`].
pub fn resolve_casa_selection_with_channel_segments(
    ms: &MeasurementSet,
    request: &MsSelection,
) -> MsResult<ResolvedMsSelection> {
    resolve_selection_with_grammar(ms, request, RowGrammar::Casa, true)
}

/// Compile the flag agent’s time expression with defaults taken from the selected MAIN row.
///
/// # Errors
/// Returns an error if selector compilation, budget sizing, or MAIN `TIME`
/// metadata reads fail.
pub fn compile_flagdata_agent_time(
    ms: &MeasurementSet,
    request: &MsSelection,
    initial_default_row: usize,
) -> MsResult<Option<TimeSelection>> {
    let rows_per_block = rows_per_block_for_budget(default_selection_budget()?)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    request
        .compile_with_row_grammar(
            ms,
            RowGrammar::FlagData {
                agent_time_default_row: Some(initial_default_row),
            },
            Some(rows_per_block),
        )
        .map(|compiled| compiled.casa_time)
}

/// Resolve flag-agent selection in bounded row blocks using the available memory budget.
///
/// # Errors
/// Returns an error if selector compilation, budget sizing, or table access fails.
pub fn resolve_flagdata_selection_with_system_budget(
    ms: &MeasurementSet,
    request: &MsSelection,
    agent_time_default_row: Option<usize>,
) -> MsResult<ResolvedMsSelection> {
    resolve_selection_with_grammar(
        ms,
        request,
        RowGrammar::FlagData {
            agent_time_default_row,
        },
        false,
    )
}

/// Resolve only matching MAIN row indices and channel selections for `flagdata`,
/// reusing `cache` across repeated structured commands without building
/// `ResolvedMsSelectionRow` facts.
///
/// # Errors
/// Returns an error if selector compilation, budget sizing, or table access fails.
pub fn resolve_flagdata_row_indices_cached(
    ms: &MeasurementSet,
    request: &MsSelection,
    agent_time_default_row: Option<usize>,
    cache: Option<&mut MsRowSelectionCache>,
) -> MsResult<(Vec<usize>, BTreeMap<i32, ChannelSelection>)> {
    let io = default_selection_budget()?;
    let rows_per_block = Some(
        rows_per_block_for_budget(io).map_err(|error| MsError::InvalidInput(error.to_string()))?,
    );
    let grammar = RowGrammar::FlagData {
        agent_time_default_row,
    };
    let mut compiled =
        request.compile_with_work(ms, grammar, rows_per_block, SelectionWork::default(), &[])?;
    let rows = if let Some(cache) = cache
        && compiled.taql_exprs.is_empty()
    {
        if !compiled.spw_ranges.is_empty() {
            let ids = resolve_spw_to_ddid(
                ms,
                &compiled.spw_ranges,
                &mut compiled.spw_channel_selections,
            )?;
            compiled.spw_data_desc_ids = Some(ids);
            compiled.spw_ranges.clear();
        }
        apply_structured_selection_cached(&compiled, ms, cache)?
    } else {
        compiled.apply_internal(ms, rows_per_block, false, SelectionWork::default())?
    };
    Ok((rows, compiled.spw_channel_selections))
}

pub(crate) fn resolve_row_indices_with_grammar(
    ms: &MeasurementSet,
    request: &MsSelection,
    grammar: RowGrammar,
) -> MsResult<Vec<usize>> {
    resolve_selection_with_grammar(ms, request, grammar, false)
        .map(|resolved| resolved.row_indices().collect())
}

fn resolve_selection_with_grammar(
    ms: &MeasurementSet,
    request: &MsSelection,
    grammar: RowGrammar,
    retain_full_segments: bool,
) -> MsResult<ResolvedMsSelection> {
    ms.resolve_rows(
        request,
        default_selection_budget()?,
        grammar,
        SelectionWork {
            retain_full_segments,
            ..Default::default()
        },
        usize::MAX,
    )
    .map(|(resolved, _)| resolved)
    .map_err(|error| match error {
        MsSelectionError::Domain(error) => error,
        other => MsError::InvalidInput(other.to_string()),
    })
}

fn default_selection_budget() -> MsResult<MsSelectionIoBudget> {
    MsSelectionIoBudget::from_system_memory(2, std::mem::size_of::<ResolvedMsSelectionRow>(), None)
        .map_err(|error| MsError::InvalidInput(error.to_string()))
}

impl CompiledMsSelection {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Set the FIELD predicate: `None` selects all; `Some([])` selects no rows.
    pub(crate) fn field(mut self, ids: Option<Vec<i32>>) -> Self {
        self.field_ids = ids;
        self
    }

    /// Select rows matching a CASA spectral-window selector and retain any
    /// channel ranges for consumers that operate inside row array cells.
    pub(crate) fn spw_selector(mut self, selector: &str) -> MsResult<Self> {
        self.spw_ranges.extend(syntax::parse_spw_ranges(selector)?);
        Ok(self)
    }

    /// Select rows matching the given DATA_DESC_IDs directly.
    pub(crate) fn data_description(mut self, ids: &[i32]) -> Self {
        syntax::restrict_ids(&mut self.data_desc_ranges, ids);
        self
    }

    /// Select rows where ANTENNA1 or ANTENNA2 matches any of the given IDs.
    pub(crate) fn antenna(mut self, ids: &[i32]) -> Self {
        self.antenna_ids.extend_from_slice(ids);
        self
    }

    fn add_baseline(&mut self, left: &[i32], right: &[i32]) {
        if let ([a], [b]) = (left, right) {
            self.baselines.push((*a, *b));
        } else {
            self.baseline_groups.push((left.to_vec(), right.to_vec()));
        }
    }

    /// Select rows matching the given STATE_IDs.
    pub(crate) fn state(mut self, ids: &[i32]) -> Self {
        syntax::restrict_ids(&mut self.state_ranges, ids);
        self
    }

    /// Add a raw TaQL WHERE expression (ANDed with other criteria).
    pub(crate) fn taql(mut self, expr: &str) -> Self {
        self.taql_exprs.push(expr.to_string());
        self
    }

    /// Convert the selection to a TaQL SELECT statement.
    ///
    /// Returns a string like `SELECT * WHERE FIELD_ID IN [0,1] AND ...`.
    pub(crate) fn to_taql(&self) -> String {
        let clauses = self.where_clauses();
        if clauses.is_empty() {
            "SELECT *".to_string()
        } else {
            format!("SELECT * WHERE {}", clauses.join(" AND "))
        }
    }

    /// Apply this selection to a MeasurementSet, returning the selected row indices.
    ///
    /// If antenna names were specified, they are resolved against the ANTENNA
    /// subtable first.
    pub(crate) fn apply(&self, ms: &MeasurementSet) -> MsResult<Vec<usize>> {
        self.clone()
            .apply_internal(ms, None, false, SelectionWork::default())
    }

    fn first_match(
        &self,
        ms: &MeasurementSet,
        rows_per_block: Option<usize>,
        work: SelectionWork<'_>,
    ) -> MsResult<Option<usize>> {
        self.clone()
            .apply_internal(ms, rows_per_block, true, work)
            .map(|rows| rows.first().copied())
    }

    fn apply_internal(
        &mut self,
        ms: &MeasurementSet,
        structured_rows_per_block: Option<usize>,
        first_only: bool,
        work: SelectionWork<'_>,
    ) -> MsResult<Vec<usize>> {
        let apply_started_at = Instant::now();

        // Resolve SPW IDs to DATA_DESC_IDs
        let resolve_spw_started_at = Instant::now();
        if !self.spw_ranges.is_empty() {
            // Keep the window predicate separate from explicit DATA_DESC_IDs:
            // the two filters intersect, and an empty match must remain FALSE.
            let ids = resolve_spw_to_ddid(ms, &self.spw_ranges, &mut self.spw_channel_selections)?;
            self.spw_data_desc_ids = Some(ids);
            self.spw_ranges.clear();
        }
        let resolve_spw_ns = resolve_spw_started_at.elapsed().as_nanos() as u64;

        // gaincal supplies this predicate even when there is no user TaQL.
        // It only needs two scalar columns, so keep the bounded scan path.
        let exclude_autocorrelations = self.taql_exprs == ["ANTENNA1!=ANTENNA2"];
        if self.taql_exprs.is_empty() || exclude_autocorrelations {
            let structured_started_at = Instant::now();
            let rows = apply_structured_selection(
                self,
                ms,
                structured_rows_per_block,
                exclude_autocorrelations,
                first_only,
                work,
            )?;
            log_selection_profile(
                "apply_structured",
                apply_started_at.elapsed().as_nanos() as u64,
                Some(format!(
                    "rows={} resolve_spw={:.3}s structured={:.3}s",
                    rows.len(),
                    resolve_spw_ns as f64 / 1_000_000_000.0,
                    structured_started_at.elapsed().as_nanos() as f64 / 1_000_000_000.0,
                )),
            );
            return Ok(rows);
        }

        let taql = self.to_taql();

        work.check()?;
        let taql_started_at = Instant::now();
        let rows = taql_selection::select_rows(ms, &taql, structured_rows_per_block, first_only)?;
        work.check()?;
        log_selection_profile(
            "apply_taql",
            apply_started_at.elapsed().as_nanos() as u64,
            Some(format!(
                "rows={} resolve_spw={:.3}s taql={:.3}s",
                rows.len(),
                resolve_spw_ns as f64 / 1_000_000_000.0,
                taql_started_at.elapsed().as_nanos() as f64 / 1_000_000_000.0,
            )),
        );
        Ok(rows)
    }

    fn where_clauses(&self) -> Vec<String> {
        let mut clauses = Vec::new();

        if let Some(ids) = &self.field_ids {
            clauses.push(if ids.is_empty() {
                "FALSE".to_string()
            } else {
                format!("FIELD_ID IN [{}]", int_list(ids))
            });
        }

        if !self.spw_ranges.is_empty() {
            clauses.push(syntax::window_predicate(&self.spw_ranges));
        }

        if let Some(ids) = &self.spw_data_desc_ids {
            clauses.push(if ids.is_empty() {
                "FALSE".to_string()
            } else {
                format!("DATA_DESC_ID IN [{}]", int_list(ids))
            });
        }

        if let Some(ranges) = &self.data_desc_ranges {
            clauses.push(syntax::id_predicate("DATA_DESC_ID", ranges.iter().copied()));
        }

        if !self.antenna_ids.is_empty() {
            let ids = int_list(&self.antenna_ids);
            clauses.push(format!("(ANTENNA1 IN [{ids}] OR ANTENNA2 IN [{ids}])"));
        }

        if !self.baselines.is_empty() || !self.baseline_groups.is_empty() {
            let mut pairs: Vec<String> = self
                .baselines
                .iter()
                .map(|(a, b)| baseline_clause(&a.to_string(), &b.to_string()))
                .collect();
            for (left, right) in &self.baseline_groups {
                let (a, b) = (int_list(left), int_list(right));
                pairs.push(format!("((ANTENNA1 IN [{a}] AND ANTENNA2 IN [{b}]) OR (ANTENNA1 IN [{b}] AND ANTENNA2 IN [{a}]))"));
            }
            clauses.push(format!("({})", pairs.join(" OR ")));
        }

        if let Some((start, end)) = self.time_range {
            clauses.push(format!("TIME>={start} AND TIME<={end}"));
        }

        if let Some(ranges) = &self.state_ranges {
            clauses.push(syntax::id_predicate("STATE_ID", ranges.iter().copied()));
        }

        for expr in &self.uv_taql_exprs {
            clauses.push(format!("({expr})"));
        }

        for expr in &self.casa_taql_exprs {
            clauses.push(format!("({expr})"));
        }

        for expr in &self.taql_exprs {
            clauses.push(format!("({expr})"));
        }

        clauses
    }
}

impl MeasurementSet {
    /// Resolve one canonical selection intent into deterministic bounded row blocks.
    ///
    /// # Errors
    /// Returns [`MsSelectionError`] if `io` is invalid or insufficient, selector
    /// compilation fails, or table access fails.
    pub fn resolve_selection(
        &self,
        request: &MsSelection,
        io: MsSelectionIoBudget,
    ) -> Result<ResolvedMsSelection, MsSelectionError> {
        self.resolve_rows(
            request,
            io,
            RowGrammar::Standard,
            SelectionWork::default(),
            usize::MAX,
        )
        .map(|(rows, _)| rows)
    }

    /// Resolve CASA's full row and channel selection grammars.
    ///
    /// Consumers use the returned channel selections for array-cell access.
    ///
    /// # Errors
    /// Returns [`MsSelectionError`] if `io` is invalid or insufficient, selector
    /// compilation fails, or table access fails.
    pub fn resolve_casa_selection(
        &self,
        request: &MsSelection,
        io: MsSelectionIoBudget,
    ) -> Result<ResolvedMsSelection, MsSelectionError> {
        self.resolve_rows(
            request,
            io,
            RowGrammar::Casa,
            SelectionWork::default(),
            usize::MAX,
        )
        .map(|(rows, _)| rows)
    }

    /// Resolve the admitted MAIN rows and compiled time selection under the supplied grammar and I/O budget.
    ///
    /// # Errors
    /// Returns [`MsSelectionError`] if `io` is invalid or insufficient, selector
    /// compilation fails, or table access fails.
    pub fn resolve_selection_with_time(
        &self,
        request: &MsSelection,
        io: MsSelectionIoBudget,
        grammar: RowGrammar,
    ) -> Result<(ResolvedMsSelection, Option<TimeSelection>), MsSelectionError> {
        self.resolve_rows(request, io, grammar, SelectionWork::default(), usize::MAX)
    }

    /// Resolve selection in limited physical row blocks with cooperative cancellation.
    /// The callback runs after each default-epoch search or projected row-facts block.
    /// General TaQL evaluation remains one operation between cancellation checks.
    ///
    /// # Errors
    /// Returns [`MsSelectionError`] if cancelled, if `io` is invalid or
    /// insufficient, or if selector compilation or table access fails.
    pub fn resolve_selection_with_time_checked(
        &self,
        request: &MsSelection,
        io: MsSelectionIoBudget,
        grammar: RowGrammar,
        cancellation: &Cancellation,
        block_limit: NonZeroUsize,
        after_block: impl Fn(MsSelectionReadBlock),
    ) -> Result<(ResolvedMsSelection, Option<TimeSelection>), MsSelectionError> {
        self.resolve_rows(
            request,
            io,
            grammar,
            SelectionWork {
                cancellation: Some(cancellation),
                after_block: Some(&after_block),
                ..Default::default()
            },
            block_limit.get(),
        )
    }

    fn resolve_rows(
        &self,
        request: &MsSelection,
        io: MsSelectionIoBudget,
        grammar: RowGrammar,
        work: SelectionWork<'_>,
        row_limit: usize,
    ) -> Result<(ResolvedMsSelection, Option<TimeSelection>), MsSelectionError> {
        if io.requested_bytes_per_row < std::mem::size_of::<ResolvedMsSelectionRow>() {
            return Err(MsSelectionError::InvalidBudget(format!(
                "requested_bytes_per_row must include the {}-byte resolved row contract",
                std::mem::size_of::<ResolvedMsSelectionRow>()
            )));
        }
        work.check()?;
        let rows_per_block = Some(rows_per_block_for_budget(io)?.min(row_limit));
        let mut compiled = request.compile_with_work(self, grammar, rows_per_block, work, &[])?;
        let selected_row_indices = compiled.apply_internal(self, rows_per_block, false, work)?;
        let taql_predicate = compiled.to_taql();
        let row_blocks =
            row_planning::plan_selected_row_blocks_limited(&selected_row_indices, io, row_limit)?;
        let selected_rows = row_planning::resolve_selected_row_facts_checked(
            self,
            &selected_row_indices,
            &row_blocks,
            work,
        )?;
        Ok((
            ResolvedMsSelection {
                request: request.clone(),
                selected_rows,
                row_blocks,
                channel_selections: compiled.spw_channel_selections,
                correlation_types: compiled.correlation_types,
                taql_predicate,
                requested_bytes_per_row: io.requested_bytes_per_row,
            },
            compiled.casa_time,
        ))
    }
}

/// One completed bounded MAIN read during selection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MsSelectionReadBlock {
    /// Number of physical rows read while finding the timerange default epoch.
    TimeDefault(usize),
    /// Number of selected rows whose facts were projected.
    RowFacts(usize),
}

#[derive(Clone, Copy, Default)]
pub(crate) struct SelectionWork<'a> {
    retain_full_segments: bool,
    cancellation: Option<&'a Cancellation>,
    after_block: Option<&'a dyn Fn(MsSelectionReadBlock)>,
}

impl SelectionWork<'_> {
    fn check(self) -> MsResult<()> {
        if self.cancellation.is_some_and(Cancellation::is_cancelled) {
            return Err(MsError::Interrupted);
        }
        Ok(())
    }

    fn finished(self, block: MsSelectionReadBlock) {
        if let Some(after_block) = self.after_block {
            after_block(block);
        }
    }
}

pub use array_expr::ArraySelection;

// MSAntennaParse::selectAntennaIds tests both orientations.
fn baseline_clause(a: &str, b: &str) -> String {
    if a == b {
        format!("(ANTENNA1=={a} AND ANTENNA2=={b})")
    } else {
        format!("((ANTENNA1=={a} AND ANTENNA2=={b}) OR (ANTENNA1=={b} AND ANTENNA2=={a}))")
    }
}

#[cfg(test)]
mod tests;
