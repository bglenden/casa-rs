// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `visstat` task wrapper over [`tool_statistics`](super::tool_statistics).

use std::path::Path;

use casa_core::RecordValue;
use casa_ms::{MeasurementSet, MsError, MsResult, MsSelection};

use super::{ToolStatisticsOptions, tool_statistics};
use crate::TransformInputView;

const COMPLEX_AXES: [&str; 6] = ["amp", "amplitude", "phase", "imag", "imaginary", "real"];

const VALID_AXES: [&str; 21] = [
    "flag",
    "antenna1",
    "antenna2",
    "feed1",
    "feed2",
    "field_id",
    "array_id",
    "data_desc_id",
    "flag_row",
    "interval",
    "scan",
    "scan_number",
    "time",
    "weight_spectrum",
    "amp",
    "amplitude",
    "phase",
    "real",
    "imag",
    "imaginary",
    "uvrange",
];

const VALID_DATA_COLUMNS: [&str; 4] = ["data", "corrected", "model", "float_data"];

const VALID_REPORTING_AXES: [&str; 3] = ["ddid", "field", "integration"];

/// Task-level options matching CASA 6.7.6.14 `visstat`.
#[derive(Debug, Clone)]
pub struct VisStatOptions {
    /// Axis to evaluate (`amplitude`, `phase`, `real`, `imag`, `uvrange`, `scan`, etc.).
    pub axis: String,
    /// Visibility column when `axis` selects a complex component.
    pub data_column: String,
    /// Respect flags (`FLAG` / `FLAG_ROW`).
    pub use_flags: bool,
    /// Spectral window / channel selection.
    pub spw: String,
    /// Field selection.
    pub field: String,
    /// When `false`, ignore `antenna`, `uvrange`, `timerange`, `correlation`,
    /// `scan`, `array`, and `observation` (matching CASA `task_visstat.py`).
    pub select_data: bool,
    /// Antenna / baseline selection.
    pub antenna: String,
    /// UV-distance selection.
    pub uvrange: String,
    /// Time range selection.
    pub timerange: String,
    /// Correlation selection.
    pub correlation: String,
    /// Scan selection.
    pub scan: String,
    /// Array ID selection.
    pub array: String,
    /// Observation ID selection.
    pub observation: String,
    /// Average visibilities in time before computing statistics.
    pub time_average: bool,
    /// Time averaging bin width quantity (e.g. `"0s"` or `"10s"`).
    pub time_bin: String,
    /// Time averaging span boundaries (`""`, `"scan"`, `"state"`, `"scan,state"`).
    pub time_span: String,
    /// Maximum baseline displacement in metres when time averaging.
    pub max_uvw_distance: f64,
    /// Optional TaQL expression.
    pub taql: String,
    /// Observing intent selection.
    pub intent: String,
    /// Reporting grouping axis (`"ddid"`, `"field"`, `"integration"`).
    pub reporting_axes: String,
    /// Include quartile/median/MAD statistics.
    pub do_quantiles: bool,
}

impl Default for VisStatOptions {
    fn default() -> Self {
        Self {
            axis: "amplitude".to_owned(),
            data_column: "data".to_owned(),
            use_flags: true,
            spw: String::new(),
            field: String::new(),
            select_data: true,
            antenna: String::new(),
            uvrange: String::new(),
            timerange: String::new(),
            correlation: String::new(),
            scan: String::new(),
            array: String::new(),
            observation: String::new(),
            time_average: false,
            time_bin: "0s".to_owned(),
            time_span: String::new(),
            max_uvw_distance: 0.0,
            taql: String::new(),
            intent: String::new(),
            reporting_axes: "ddid".to_owned(),
            do_quantiles: true,
        }
    }
}

/// Compute `visstat` statistics for a MeasurementSet or Multi-MS at `vis`.
///
/// # Errors
/// Returns an error if any parameter is invalid, `vis` cannot be opened, or
/// the selection yields zero rows or fails column validation.
pub fn visstat(
    vis: &Path,
    options: &VisStatOptions,
    model_input: &dyn TransformInputView,
) -> MsResult<RecordValue> {
    let ms = MeasurementSet::open(vis)?;
    visstat_ms(&ms, options, model_input)
}

/// Compute `visstat` statistics on an already-opened [`MeasurementSet`].
///
/// # Errors
/// Returns an error if any parameter is invalid or statistics reduction fails.
pub fn visstat_ms(
    ms: &MeasurementSet,
    options: &VisStatOptions,
    model_input: &dyn TransformInputView,
) -> MsResult<RecordValue> {
    let axis = options.axis.trim().to_ascii_lowercase();
    if !VALID_AXES.contains(&axis.as_str()) {
        return Err(MsError::InvalidInput(format!(
            "Unsupported visstat axis: {}",
            options.axis
        )));
    }
    let data_column = options.data_column.trim().to_ascii_lowercase();
    if !VALID_DATA_COLUMNS.contains(&data_column.as_str()) {
        return Err(MsError::InvalidInput(format!(
            "Unsupported visstat datacolumn: {}",
            options.data_column
        )));
    }
    let reporting_axes = options.reporting_axes.trim().to_ascii_lowercase();
    if !reporting_axes.is_empty() && !VALID_REPORTING_AXES.contains(&reporting_axes.as_str()) {
        return Err(MsError::InvalidInput(format!(
            "Unsupported visstat reportingaxes: {}",
            options.reporting_axes
        )));
    }

    let (column, complex_value) = if COMPLEX_AXES.contains(&axis.as_str()) {
        (data_column.to_ascii_uppercase(), axis)
    } else {
        (axis.to_ascii_uppercase(), String::new())
    };

    let non_empty = |text: &str| (!text.is_empty()).then(|| text.to_owned());
    let selection = if options.select_data {
        MsSelection {
            spw: non_empty(&options.spw),
            field: non_empty(&options.field),
            antenna: non_empty(&options.antenna),
            uvrange: non_empty(&options.uvrange),
            timerange: non_empty(&options.timerange),
            correlation: non_empty(&options.correlation),
            scan: non_empty(&options.scan),
            array: non_empty(&options.array),
            observation: non_empty(&options.observation),
            intent: non_empty(&options.intent),
            msselect: non_empty(&options.taql),
            ..Default::default()
        }
    } else {
        MsSelection {
            spw: non_empty(&options.spw),
            field: non_empty(&options.field),
            intent: non_empty(&options.intent),
            msselect: non_empty(&options.taql),
            ..Default::default()
        }
    };

    tool_statistics(
        ms,
        &ToolStatisticsOptions {
            column,
            complex_value,
            use_flags: options.use_flags,
            use_weights: false,
            selection,
            reporting_axes,
            time_average: options.time_average,
            time_bin: options.time_bin.clone(),
            time_span: options.time_span.clone(),
            max_uvw_distance: options.max_uvw_distance,
            quantiles: options.do_quantiles,
            legacy: false,
        },
        model_input,
    )
}
