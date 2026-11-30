// SPDX-License-Identifier: LGPL-3.0-or-later
//! Storage reads for the scalar facts that determine an observation summary.

use std::collections::BTreeMap;
use std::path::Path;

use casa_tables::Table;

use super::{ObservationError, is_msv4_store};
use crate::listobs::{ListObsOptions, ListObsSummary};
use crate::subtables::has_column;
use crate::tool_scan_summary::{take_double, take_integer};
use crate::{MeasurementSet, MsError, MsReadPlan, MsResult, MsSelectionIoBudget};

#[cfg(all(unix, feature = "msv4"))]
mod acquired_times;
#[cfg(all(unix, feature = "msv4"))]
pub(super) use acquired_times::{
    field_window_membership, fields_at_times, read_acquired_times, scans_at_times,
};
#[cfg(all(unix, feature = "msv4"))]
mod msv4;
#[cfg(all(unix, feature = "msv4"))]
pub use msv4::{Msv4FlagRow, Msv4FlagSelection, Msv4SummarySource, visit_msv4_flag_rows};
#[cfg(all(unix, feature = "msv4"))]
mod row_count;
#[cfg(all(unix, feature = "msv4"))]
pub(super) use row_count::count_acquired_rows;
#[cfg(unix)]
mod uv_coverage;
#[cfg(unix)]
pub use uv_coverage::{UvCoverageSample, UvCoverageSource, summarize_uv_coverage};

/// A plain observation summary could not be read.
#[derive(Debug, thiserror::Error)]
pub enum PlainSummaryError {
    /// The MSv2 root or its linked descriptors could not be opened.
    #[error("{0}")]
    Open(#[source] MsError),
    /// A summary column or descriptor could not be interpreted.
    #[error(transparent)]
    Summary(#[from] MsError),
    /// A store feature could not be represented by this summary or read.
    #[error(transparent)]
    Observation(#[from] ObservationError),
    /// A supported MSv4 summary selector could not be resolved.
    #[error("{reason}")]
    Selector {
        /// The name of the task parameter to report.
        parameter: &'static str,
        /// The specific syntax or identity the request could not use.
        reason: String,
    },
}

/// Summarize a store without reading visibility or FLAG values, optionally
/// selecting by field, scan, time and spectral window.
/// MSv2 reads its scalar rows in native order, including those with identical
/// coordinates or different STATE rows of the same intent. An MSv4 summary
/// uses base-group acquisitions and the catalogue's equivalent metadata.
///
/// # Errors
/// The store cannot be opened or summarized, the request selects by other
/// axes or requests an unflagged fraction, or MSv4 cannot provide the required
/// identities.
pub fn summarize_plain(
    path: &Path,
    options: &ListObsOptions,
) -> Result<ListObsSummary, PlainSummaryError> {
    if !options.supports_plain_summary_selection() || options.listunfl {
        return Err(ObservationError::Unsupported {
            what: "selectors other than field, scan, timerange and spw, or unflagged counts in the plain observation summary",
        }
        .into());
    }
    if is_msv4_store(path) {
        #[cfg(all(unix, feature = "msv4"))]
        return msv4::summarize(path, options);
        #[cfg(not(all(unix, feature = "msv4")))]
        return Err(ObservationError::Unsupported {
            what: "an MSv4 summary in this build",
        }
        .into());
    }
    // Keep the MSv2 summary's opening semantics, including read-only
    // stores that have no usable table.lock.
    let ms = MeasurementSet::open(path).map_err(PlainSummaryError::Open)?;
    Ok(ListObsSummary::from_ms_with_options(&ms, options)?)
}

pub(crate) struct ScanRow {
    pub observation_id: i32,
    pub array_id: i32,
    pub scan_number: i32,
    pub field_id: i32,
    pub description: i32,
    /// The source's STATE_ID (MSv2) or partition whose scan intents apply (MSv4).
    pub intent_key: i32,
    pub count: u32,
    pub time: f64,
    pub interval_seconds: f64,
    /// Sum of the row exposures, or the one exposure for a single native row.
    pub exposure_seconds: f64,
    pub unflagged_row_fraction: f64,
}

type ScanKey = (i32, i32, i32);

pub(crate) struct ScanRows {
    pub rows: Vec<ScanRow>,
    pub time_ranges: BTreeMap<ScanKey, (f64, f64)>,
}

impl ScanRows {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            rows: Vec::with_capacity(capacity),
            time_ranges: BTreeMap::new(),
        }
    }

    pub fn push(&mut self, row: ScanRow) {
        let begin = row.time - row.interval_seconds / 2.0;
        let end = row.time + row.interval_seconds / 2.0;
        let range = self
            .time_ranges
            .entry((row.observation_id, row.array_id, row.scan_number))
            .or_insert((begin, end));
        range.0 = range.0.min(begin);
        range.1 = range.1.max(end);
        self.rows.push(row);
    }
}

pub(crate) fn msv2_scan_rows(
    ms: &MeasurementSet,
    selected_rows: Option<&[usize]>,
    unflagged_fractions: Option<&[f64]>,
) -> MsResult<ScanRows> {
    let table = ms.main_table();
    let has_exposure = has_column(table, "EXPOSURE");
    let mut columns = vec![
        "OBSERVATION_ID",
        "ARRAY_ID",
        "SCAN_NUMBER",
        "FIELD_ID",
        "DATA_DESC_ID",
        "STATE_ID",
        "TIME",
        "INTERVAL",
    ];
    if has_exposure {
        columns.push("EXPOSURE");
    }
    let mut rows = ScanRows::with_capacity(table.row_count());
    let row_numbers = selected_rows
        .map(|rows| rows.to_vec())
        .unwrap_or_else(|| (0..table.row_count()).collect());
    let row_chunk_rows = planned_scalar_scan_rows(row_numbers.len(), 6 * 4 + 3 * 8)?;
    let mut row_offset = 0;
    for row_chunk in row_numbers.chunks(row_chunk_rows) {
        let mut values = table.required_scalar_columns_owned_for_rows(&columns, row_chunk)?;
        let observation_values = take_integer(&mut values, "OBSERVATION_ID")?;
        let array_values = take_integer(&mut values, "ARRAY_ID")?;
        let scan_values = take_integer(&mut values, "SCAN_NUMBER")?;
        let field_values = take_integer(&mut values, "FIELD_ID")?;
        let data_desc_values = take_integer(&mut values, "DATA_DESC_ID")?;
        let state_values = take_integer(&mut values, "STATE_ID")?;
        let time_values = take_double(&mut values, "TIME")?;
        let interval_values = take_double(&mut values, "INTERVAL")?;
        let exposure_values = if has_exposure {
            Some(take_double(&mut values, "EXPOSURE")?)
        } else {
            None
        };
        for row_slot in 0..row_chunk.len() {
            let observation_id = observation_values[row_slot];
            let array_id = array_values[row_slot];
            let scan_number = scan_values[row_slot];
            let field_id = field_values[row_slot];
            let data_desc_id = data_desc_values[row_slot];
            let state_id = state_values[row_slot];
            let time = time_values[row_slot];
            let interval = interval_values[row_slot];
            let exposure = exposure_values
                .as_ref()
                .map(|values| values[row_slot])
                .unwrap_or(interval);
            let unflagged_row_fraction =
                unflagged_fractions.map_or(0.0, |fractions| fractions[row_offset + row_slot]);
            rows.push(ScanRow {
                observation_id,
                array_id,
                scan_number,
                field_id,
                description: data_desc_id,
                intent_key: state_id,
                count: 1,
                time,
                interval_seconds: interval,
                exposure_seconds: exposure,
                unflagged_row_fraction,
            });
        }
        row_offset += row_chunk.len();
    }

    Ok(rows)
}
pub(crate) fn planned_scalar_scan_rows(
    row_count: usize,
    requested_bytes_per_row: usize,
) -> MsResult<usize> {
    if row_count == 0 {
        return Ok(1);
    }
    let budget = MsSelectionIoBudget::from_system_memory(1, requested_bytes_per_row, None)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    MsReadPlan::new(row_count, budget)
        .map(|plan| plan.rows_per_block)
        .map_err(|error| MsError::InvalidInput(error.to_string()))
}

pub(crate) struct UsageColumns {
    pub field_values: Vec<i32>,
    pub observation_values: Vec<i32>,
    pub array_values: Vec<i32>,
    pub antenna1_values: Vec<i32>,
    pub antenna2_values: Vec<i32>,
    pub data_desc_values: Vec<i32>,
    pub time_values: Vec<f64>,
    pub interval_values: Vec<f64>,
}

pub(crate) fn msv2_usage_columns(table: &Table, row_chunk: &[usize]) -> MsResult<UsageColumns> {
    const COLUMNS: [&str; 8] = [
        "FIELD_ID",
        "OBSERVATION_ID",
        "ARRAY_ID",
        "ANTENNA1",
        "ANTENNA2",
        "DATA_DESC_ID",
        "TIME",
        "INTERVAL",
    ];
    let mut values = table.required_scalar_columns_owned_for_rows(&COLUMNS, row_chunk)?;
    Ok(UsageColumns {
        field_values: take_integer(&mut values, "FIELD_ID")?,
        observation_values: take_integer(&mut values, "OBSERVATION_ID")?,
        array_values: take_integer(&mut values, "ARRAY_ID")?,
        antenna1_values: take_integer(&mut values, "ANTENNA1")?,
        antenna2_values: take_integer(&mut values, "ANTENNA2")?,
        data_desc_values: take_integer(&mut values, "DATA_DESC_ID")?,
        time_values: take_double(&mut values, "TIME")?,
        interval_values: take_double(&mut values, "INTERVAL")?,
    })
}
