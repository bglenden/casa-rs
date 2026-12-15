// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-dish time averaging (`sdtimeaverage`).

use std::path::Path;

use casa_core::quanta::{Quantity, Unit};
use casa_ms::observation_io::is_msv4_store;
use casa_ms::{MeasurementSet, MsSelection, flagversions_dir};
use casa_mstransform::{
    MsTransformReport, MsTransformRequest, MsTransformTaskOptions, MsTransformTiling,
    TimeAverageOptions, TransformDataColumn, TransformTaskHistory, mstransform_task,
};

/// Configuration for single-dish time averaging (`sdtimeaverage`).
#[derive(Debug, Clone)]
pub struct SingleDishTimeAverage<'a> {
    /// Input single-dish MeasurementSet (MSv2 or MSv4).
    pub infile: &'a Path,
    /// Data column to read (`"float_data"`, `"data"`, `"corrected"`, or `"corrected_data"`).
    /// When `"float_data"` or `"data"` is absent, falls back to the alternative column when available.
    pub datacolumn: &'a str,
    /// Field selection (`""` selects all).
    pub field: &'a str,
    /// Spectral window / channel selection (`""` selects all).
    pub spw: &'a str,
    /// Time range selection (`""` selects all).
    pub timerange: &'a str,
    /// Scan selection (`""` selects all).
    pub scan: &'a str,
    /// Antenna selection (`""` selects all). Single-dish autocorrelation suffix `&&&` is appended when `&` is absent.
    pub antenna: &'a str,
    /// Time averaging bin width (`"all"`, `""`, `"0s"`, or a time quantity such as `"10s"`).
    pub timebin: &'a str,
    /// Boundaries allowed within a bin (`"scan"`, `"state"`, `"field"`, or `""`).
    pub timespan: &'a str,
    /// Destination MeasurementSet path (must not exist or overlap `infile`).
    pub outfile: &'a Path,
    /// Optional task provenance recorded in output `HISTORY`.
    pub history: Option<TransformTaskHistory>,
}

/// Time-average a single-dish MeasurementSet and write a new MeasurementSet (`sdtimeaverage`).
///
/// # Errors
/// Returns an error if input/output paths are missing, overlap, or already exist,
/// if `datacolumn` or `timebin` is invalid, or if the underlying transform fails.
pub fn time_average(request: &SingleDishTimeAverage<'_>) -> Result<MsTransformReport, String> {
    validate_ms_io_paths(request.infile, request.outfile)?;
    let data_column = resolve_time_average_column(request.infile, request.datacolumn)?;
    let antenna = single_dish_antenna_selector(request.antenna);
    let time_averaging = parse_timebin_and_timespan(request.timebin, request.timespan)?;

    let selection = MsSelection {
        selectdata: true,
        field: nonempty(request.field),
        spw: nonempty(request.spw),
        timerange: nonempty(request.timerange),
        scan: nonempty(request.scan),
        antenna: nonempty(&antenna),
        ..MsSelection::default()
    };

    let options = MsTransformTaskOptions {
        time_averaging,
        tiling: Some(MsTransformTiling::Standard),
        preserve_ids: false,
        ddi_start: 0,
        use_weight_spectrum: false,
        history: request.history.clone(),
        ..MsTransformTaskOptions::default()
    };

    mstransform_task(
        &MsTransformRequest {
            input_ms: request.infile.to_path_buf(),
            output_ms: request.outfile.to_path_buf(),
            spw: request.spw.to_string(),
            width: 1,
            data_column,
            selection,
            keep_flags: true,
        },
        &options,
    )
    .map_err(|error| error.to_string())
}

pub(super) fn validate_ms_io_paths(infile: &Path, outfile: &Path) -> Result<(), String> {
    if infile.as_os_str().is_empty() || !infile.exists() {
        return Err("Visibility data set not found - please verify the name.".into());
    }
    if outfile.as_os_str().is_empty() || outfile.to_string_lossy().trim().is_empty() {
        return Err("Please specify outputvis.".into());
    }
    if outfile.symlink_metadata().is_ok() {
        return Err(format!(
            "Output MS {} already exists - will not overwrite it.",
            outfile.display()
        ));
    }
    if flagversions_dir(outfile).exists() {
        return Err(format!(
            "The flagversions {} for the output MS already exists. Please delete it.",
            flagversions_dir(outfile).display()
        ));
    }
    if casa_calibration::paths::overlap(infile, outfile).map_err(|error| error.to_string())? {
        return Err("The input and output MeasurementSets overlap.".into());
    }
    Ok(())
}

pub(super) fn parse_averaging_data_column(
    name: &str,
    allow_extended: bool,
) -> Result<TransformDataColumn, String> {
    match name.trim().to_ascii_lowercase().as_str() {
        "data" => Ok(TransformDataColumn::Data),
        "float_data" => Ok(TransformDataColumn::FloatData),
        "corrected" | "corrected_data" => Ok(TransformDataColumn::CorrectedData),
        "model" | "model_data" if allow_extended => Ok(TransformDataColumn::ModelData),
        "all" if allow_extended => Ok(TransformDataColumn::All),
        "data,model,corrected" if allow_extended => Ok(TransformDataColumn::DataModelCorrected),
        _ => Err(format!("Invalid data column name: {name}")),
    }
}

fn resolve_time_average_column(
    infile: &Path,
    datacolumn: &str,
) -> Result<TransformDataColumn, String> {
    let lower = datacolumn.trim().to_ascii_lowercase();
    if is_msv4_store(infile) {
        if lower == "float_data" {
            tracing::info!("No FLOAT_DATA column on MSv4. DATA column will be used alternatively.");
            return Ok(TransformDataColumn::Data);
        }
        return parse_averaging_data_column(datacolumn, false);
    }

    let ms = MeasurementSet::open(infile).map_err(|error| error.to_string())?;
    let schema = ms.main_table().schema();
    let has_float_data = schema.is_some_and(|s| s.contains_column("FLOAT_DATA"));
    let has_data = schema.is_some_and(|s| s.contains_column("DATA"));

    if lower == "float_data" && !has_float_data && has_data {
        tracing::info!("No FLOAT_DATA column. DATA column will be used alternatively.");
        return Ok(TransformDataColumn::Data);
    }
    if lower == "data" && has_float_data && !has_data {
        tracing::info!("No DATA column. FLOAT_DATA column will be used alternatively.");
        return Ok(TransformDataColumn::FloatData);
    }

    parse_averaging_data_column(datacolumn, false)
}

fn single_dish_antenna_selector(antenna: &str) -> String {
    if !antenna.is_empty() && !antenna.contains('&') {
        format!("{antenna}&&&")
    } else {
        antenna.to_string()
    }
}

fn parse_timebin_and_timespan(
    timebin: &str,
    timespan: &str,
) -> Result<Option<TimeAverageOptions>, String> {
    let span_lower = timespan.to_ascii_lowercase();
    let span_scans = span_lower.contains("scan");
    let span_states = span_lower.contains("state");
    let span_fields = span_lower.contains("field");

    if span_scans && span_states {
        tracing::warn!(
            "Explicitly both 'scan' and 'state' were specified in 'timespan'. \
             If 'state' distinguishes OBSERVE_TARGET#ON_SOURCE / OBSERVE_TARGET#OFF_SOURCE, \
             these two states are mixed, and unexpectedly averaged results might be generated. \
             Please specify timespan = 'scan' to separate ON_SOURCE and OFF_SOURCE."
        );
    }

    let interval_seconds = if timebin.eq_ignore_ascii_case("all") || timebin.is_empty() {
        f64::MAX
    } else {
        parse_timebin_seconds(timebin)?
    };

    if !interval_seconds.is_finite() {
        return Err(format!("Invalid timebin value: {timebin:?}"));
    }
    if interval_seconds < 0.0 {
        return Err("Parameter timebin must be >= '0s' to do time averaging".into());
    }
    if interval_seconds == 0.0 {
        tracing::warn!("Parameter timebin equals zero. No averaging will be performed.");
        return Ok(None);
    }

    Ok(Some(TimeAverageOptions {
        interval_seconds,
        span_scans,
        span_states,
        span_fields,
        max_uvw_distance: 0.0,
    }))
}

fn parse_timebin_seconds(timebin: &str) -> Result<f64, String> {
    let quantity = Quantity::read(timebin).map_err(|error| {
        format!("Illegal input units or format for timebin {timebin:?}: {error}")
    })?;
    if quantity.unit() == Quantity::dimensionless(0.0).unit() {
        return Ok(quantity.value());
    }
    let seconds = Unit::new("s").expect("seconds unit is valid");
    quantity
        .get_value_in(&seconds)
        .map_err(|_| format!("timebin {timebin:?} must be convertible to seconds"))
}

pub(super) fn nonempty(text: &str) -> Option<String> {
    (!text.is_empty()).then(|| text.to_string())
}
