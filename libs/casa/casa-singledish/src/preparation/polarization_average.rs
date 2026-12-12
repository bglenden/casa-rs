// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-dish polarization averaging (`sdpolaverage`).

use std::path::Path;

use casa_ms::observation_io::is_msv4_store;
use casa_ms::{MeasurementSet, MsSelection};
use casa_mstransform::{
    MsTransformReport, MsTransformRequest, MsTransformTaskOptions, MsTransformTiling,
    SingleDishPolarizationAverage, TransformTaskHistory, mstransform_task,
};

use super::time_average::{nonempty, parse_averaging_data_column, validate_ms_io_paths};

/// Configuration for single-dish polarization averaging (`sdpolaverage`).
#[derive(Debug, Clone)]
pub struct SingleDishPolAverage<'a> {
    /// Input single-dish MeasurementSet (MSv2).
    pub infile: &'a Path,
    /// Data column to read (`"data"`, `"float_data"`, `"corrected"`, or `"corrected_data"`).
    pub datacolumn: &'a str,
    /// Antenna selection (`""` selects all).
    pub antenna: &'a str,
    /// Field selection (`""` selects all).
    pub field: &'a str,
    /// Spectral window / channel selection (`""` selects all).
    pub spw: &'a str,
    /// Time range selection (`""` selects all).
    pub timerange: &'a str,
    /// Scan selection (`""` selects all).
    pub scan: &'a str,
    /// Scan intent selection (`""` selects all).
    pub intent: &'a str,
    /// Polarization averaging mode (`""` for passthrough, `"stokes"`, or `"geometric"`).
    pub polaverage: &'a str,
    /// Destination MeasurementSet path (must not exist or overlap `infile`).
    pub outfile: &'a Path,
    /// Optional task provenance recorded in output `HISTORY`.
    pub history: Option<TransformTaskHistory>,
}

/// Average single-dish spectra over orthogonal polarization pairs (`sdpolaverage`).
///
/// # Errors
/// Returns an error if input/output paths are missing, overlap, or already exist,
/// if `datacolumn` or `polaverage` is invalid, or if the underlying transform fails.
pub fn polarization_average(
    request: &SingleDishPolAverage<'_>,
) -> Result<MsTransformReport, String> {
    validate_ms_io_paths(request.infile, request.outfile)?;
    let data_column = parse_averaging_data_column(request.datacolumn, true)?;
    let single_dish_polarization = parse_polaverage_mode(request.polaverage)?;

    if single_dish_polarization.is_some() && !is_msv4_store(request.infile) {
        warn_if_single_polarization(request.infile);
    }

    let selection = MsSelection {
        selectdata: true,
        antenna: nonempty(request.antenna),
        field: nonempty(request.field),
        spw: nonempty(request.spw),
        timerange: nonempty(request.timerange),
        scan: nonempty(request.scan),
        intent: nonempty(request.intent),
        ..MsSelection::default()
    };

    let options = MsTransformTaskOptions {
        single_dish_polarization,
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

fn parse_polaverage_mode(mode: &str) -> Result<Option<SingleDishPolarizationAverage>, String> {
    match mode.trim() {
        "" => Ok(None),
        "stokes" => Ok(Some(SingleDishPolarizationAverage::Stokes)),
        "geometric" => Ok(Some(SingleDishPolarizationAverage::Geometric)),
        other => Err(format!(
            "Unsupported polaverage mode {other:?}; expected '', 'stokes', or 'geometric'."
        )),
    }
}

fn warn_if_single_polarization(infile: &Path) {
    let Ok(ms) = MeasurementSet::open(infile) else {
        return;
    };
    let Ok(pol) = ms.polarization() else {
        return;
    };
    let all_single = (0..pol.row_count()).all(|row| {
        pol.flag_row(row).unwrap_or(false) || pol.num_corr(row).is_ok_and(|count| count == 1)
    });
    if pol.row_count() > 0 && all_single {
        tracing::warn!("Skip polarization average because number of polarizations is 1.");
    }
}
