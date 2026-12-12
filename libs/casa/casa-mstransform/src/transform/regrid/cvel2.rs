// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `cvel2` task driver over [`mstransform_task`](crate::transform::mstransform_task).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use casa_core::cancellation::Cancellation;
use casa_ms::MeasurementSet;
use casa_ms::schema::main_table::OptionalMainColumn;
use casa_ms::selection::MsSelection;
use casa_tables::{Table, TableInfo, TableOptions};

use crate::transform::task_history::TransformTaskHistory;
use crate::transform::{
    MsRegridOptions, MsTransformError, MsTransformReport, MsTransformRequest,
    MsTransformTaskOptions, TransformDataColumn, data_description_spw_map, mstransform_task,
    multi_ms, scalar_i32,
};

/// Options matching CASA 6.7.6.14 `cvel2`.
#[derive(Debug, Clone)]
pub struct Cvel2Options {
    /// Input MeasurementSet or Multi-MS path.
    pub input_ms: PathBuf,
    /// Output MeasurementSet or Multi-MS path.
    pub output_ms: PathBuf,
    /// Preserve Multi-MS structure when input is an MMS and SPW combination can run per sub-MS.
    pub keep_mms: bool,
    /// Hidden parameter in CASA (`passall=True` warns and is ignored).
    pub pass_all: bool,
    /// Field selection.
    pub field: String,
    /// Spectral window / channel selection.
    pub spw: String,
    /// Scan selection.
    pub scan: String,
    /// Antenna / baseline selection.
    pub antenna: String,
    /// Correlation selection.
    pub correlation: String,
    /// Time range selection.
    pub timerange: String,
    /// Observing intent selection.
    pub intent: String,
    /// Sub-array selection.
    pub array: String,
    /// UV-distance selection.
    pub uvrange: String,
    /// Observation ID selection.
    pub observation: String,
    /// Feed selection.
    pub feed: String,
    /// Visibility column(s) to regrid (`all`, `data`, `corrected`, `model`, etc.).
    pub data_column: String,
    /// Regridding mode (`channel`, `channel_b`, `frequency`, `velocity`).
    pub mode: String,
    /// Number of output channels (`-1` = automatic).
    pub nchan: i64,
    /// Start channel, frequency quantity, or velocity quantity.
    pub start: String,
    /// Channel width (integer step or frequency/velocity quantity).
    pub width: String,
    /// Spectral interpolation method (`nearest`, `linear`, `spline`, `fftshift`, `cubic`).
    pub interpolation: String,
    /// Direction or field ID for frame conversion.
    pub phasecenter: String,
    /// Rest frequency quantity string for velocity modes.
    pub restfreq: String,
    /// Output frequency reference frame (`LSRK`, `BARY`, `TOPO`, `SOURCE`, etc.).
    pub outframe: String,
    /// Velocity convention (`radio` or `optical`).
    pub veltype: String,
    /// Apply Hanning smoothing before regridding.
    pub hanning: bool,
    /// Optional HISTORY entry to append to `output_ms`.
    pub history: Option<TransformTaskHistory>,
    /// Optional cooperative cancellation token.
    pub cancel: Option<Cancellation>,
}

impl Default for Cvel2Options {
    fn default() -> Self {
        Self {
            input_ms: PathBuf::new(),
            output_ms: PathBuf::new(),
            keep_mms: true,
            pass_all: false,
            field: String::new(),
            spw: String::new(),
            scan: String::new(),
            antenna: String::new(),
            correlation: String::new(),
            timerange: String::new(),
            intent: String::new(),
            array: String::new(),
            uvrange: String::new(),
            observation: String::new(),
            feed: String::new(),
            data_column: "all".to_owned(),
            mode: "channel".to_owned(),
            nchan: -1,
            start: "0".to_owned(),
            width: "1".to_owned(),
            interpolation: "linear".to_owned(),
            phasecenter: String::new(),
            restfreq: String::new(),
            outframe: String::new(),
            veltype: "radio".to_owned(),
            hanning: false,
            history: None,
            cancel: None,
        }
    }
}

/// Run CASA 6.7.6.14-compatible `cvel2` spectral regridding and SPW combination.
///
/// # Errors
/// Returns an error if `output_ms` is empty or already exists, MMS heuristics
/// refuse parallel SPW combination (`Unable to continue with MMS processing`),
/// regridding parameters are invalid, or `mstransform_task` fails.
pub fn cvel2(options: &Cvel2Options) -> Result<MsTransformReport, MsTransformError> {
    if options.output_ms.as_os_str().is_empty() {
        return Err(MsTransformError::PrepareOutput {
            path: String::new(),
            reason: "Must provide output data set name in parameter outputvis.".into(),
        });
    }
    if options.pass_all {
        tracing::warn!("Parameter passall=True is not supported in cvel2");
    }

    let (data_column, explicit_cols) = parse_cvel2_data_column(&options.data_column)?;

    if options.keep_mms
        && let Some(members) = multi_ms::members(&options.input_ms)?
    {
        validate_cvel2_mms(&options.input_ms, &options.spw, &members)?;
    }

    let non_empty = |text: &str| (!text.trim().is_empty()).then(|| text.to_owned());
    let request = MsTransformRequest {
        input_ms: options.input_ms.clone(),
        output_ms: options.output_ms.clone(),
        spw: options.spw.clone(),
        width: 1,
        data_column,
        selection: MsSelection {
            field: non_empty(&options.field),
            spw: non_empty(&options.spw),
            scan: non_empty(&options.scan),
            antenna: non_empty(&options.antenna),
            correlation: non_empty(&options.correlation),
            timerange: non_empty(&options.timerange),
            intent: non_empty(&options.intent),
            array: non_empty(&options.array),
            uvrange: non_empty(&options.uvrange),
            observation: non_empty(&options.observation),
            feed: non_empty(&options.feed),
            ..Default::default()
        },
        keep_flags: false,
    };

    let task_options = MsTransformTaskOptions {
        cancel: options.cancel.clone(),
        visibility_columns: explicit_cols,
        combine_spws: true,
        hanning: options.hanning,
        keep_mms: Some(options.keep_mms),
        history: options.history.clone(),
        regrid: Some(MsRegridOptions {
            mode: options.mode.to_ascii_lowercase(),
            nchan: options.nchan,
            start: options.start.clone(),
            width: options.width.clone(),
            nspw: 1,
            interpolation: options.interpolation.to_ascii_lowercase(),
            phasecenter: options.phasecenter.clone(),
            restfreq: options.restfreq.clone(),
            outframe: options.outframe.clone(),
            veltype: options.veltype.to_ascii_lowercase(),
            preaverage: false,
        }),
        ..Default::default()
    };

    mstransform_task(&request, &task_options)
}

fn parse_cvel2_data_column(
    text: &str,
) -> Result<(TransformDataColumn, Option<Vec<OptionalMainColumn>>), MsTransformError> {
    let norm = text.trim().to_ascii_uppercase();
    match norm.as_str() {
        "" | "ALL" => Ok((TransformDataColumn::All, None)),
        "DATA" => Ok((TransformDataColumn::Data, None)),
        "CORRECTED" | "CORRECTED_DATA" => Ok((TransformDataColumn::CorrectedData, None)),
        "MODEL" | "MODEL_DATA" => Ok((TransformDataColumn::ModelData, None)),
        "FLOAT_DATA" => Ok((TransformDataColumn::FloatData, None)),
        "LAG_DATA" => Ok((TransformDataColumn::LagData, None)),
        "DATA,MODEL,CORRECTED" => Ok((TransformDataColumn::DataModelCorrected, None)),
        "FLOAT_DATA,DATA" => Ok((TransformDataColumn::FloatDataAndData, None)),
        "LAG_DATA,DATA" => Ok((TransformDataColumn::LagDataAndData, None)),
        _ => Err(MsTransformError::Spectrum(format!(
            "Unsupported datacolumn {:?} for cvel2",
            text
        ))),
    }
}

fn validate_cvel2_mms(
    input_ms: &Path,
    spw: &str,
    members: &[PathBuf],
) -> Result<(), MsTransformError> {
    let axis = fs::read_to_string(input_ms.join("table.info"))
        .ok()
        .and_then(|content| {
            TableInfo::parse(&content)
                .readme
                .into_iter()
                .find_map(|line| line.strip_prefix("AxisType = ").map(str::to_string))
        })
        .unwrap_or_default();
    if axis == "scan" {
        return Ok(());
    }
    let input =
        MeasurementSet::open(input_ms).map_err(|source| MsTransformError::OpenMeasurementSet {
            path: input_ms.display().to_string(),
            source,
        })?;
    let spw_expr = if spw.trim().is_empty() { "*" } else { spw };
    let selected =
        input
            .resolve_spw_selector(spw_expr)
            .map_err(|source| MsTransformError::InvalidSpw {
                selector: spw.to_owned(),
                reason: source.to_string(),
            })?;
    let required_spws: BTreeSet<i32> = selected.spw_ids().iter().map(|&id| id as i32).collect();
    let ddid_to_spw = data_description_spw_map(&input)?;
    for member in members {
        let table = Table::open(TableOptions::new(member)).map_err(|source| {
            MsTransformError::MutateMeasurementSet {
                path: member.display().to_string(),
                source: Box::new(source),
            }
        })?;
        let values = table
            .column_accessor("DATA_DESC_ID")
            .and_then(|col| col.scalar_cells_owned())
            .map_err(|source| MsTransformError::MutateMeasurementSet {
                path: member.display().to_string(),
                source: Box::new(source),
            })?;
        let mut present = BTreeSet::new();
        for (row, value) in values.into_iter().enumerate() {
            let ddid = scalar_i32(value.as_ref(), "DATA_DESC_ID", row)?;
            if let Some(&spw_id) = ddid_to_spw.get(&ddid) {
                present.insert(spw_id);
            }
        }
        if !required_spws.is_subset(&present) {
            return Err(MsTransformError::MultiMsScanSpan);
        }
    }
    Ok(())
}
