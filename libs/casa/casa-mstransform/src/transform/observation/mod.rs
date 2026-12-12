// SPDX-License-Identifier: LGPL-3.0-or-later
//! Store-agnostic `split` and `mstransform` execution over [`casa_observation`]
//! for MSv2 and MSv4 inputs producing either MSv2 or MSv4 outputs (#1055).

#[cfg(all(unix, feature = "msv4"))]
mod process;
#[cfg(all(unix, feature = "msv4"))]
mod stream;
#[cfg(all(unix, feature = "msv4"))]
mod write;

use super::{
    MsTransformError, MsTransformReport, MsTransformRequest, MsTransformTaskOptions,
    MsTransformTiling, TransformDataColumn, TransformOutputFormat,
};

pub(crate) fn run_observation_transform(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
) -> Result<MsTransformReport, MsTransformError> {
    preflight_c6(request, options)?;
    #[cfg(all(unix, feature = "msv4"))]
    {
        process::execute(request, options, None)
    }
    #[cfg(not(all(unix, feature = "msv4")))]
    {
        let _ = request;
        Err(c6_refusal(
            "outformat",
            "MSv4 transforms require building with the msv4 feature (#1055)",
        ))
    }
}

fn preflight_c6(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
) -> Result<(), MsTransformError> {
    if options.multi_ms.is_some_and(|m| m.create) {
        return Err(c6_refusal(
            "createmms",
            "createmms is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if options
        .tiling
        .as_ref()
        .is_some_and(|t| !matches!(t, MsTransformTiling::Standard))
    {
        return Err(c6_refusal(
            "tileshape",
            "custom tileshape is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if options.preserve_ids {
        return Err(c6_refusal(
            "reindex",
            "reindex=False is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if options.ddi_start > 0 {
        return Err(c6_refusal(
            "ddistart",
            "ddistart > 0 is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if let Some(regrid) = &options.regrid {
        if regrid.nspw != 1 {
            return Err(c6_refusal("nspw", "MSv4 regridding requires nspw=1"));
        }
        let combinations = [
            ("phasecenter", !regrid.phasecenter.trim().is_empty()),
            ("hanning", options.hanning),
            ("timeaverage", options.time_averaging.is_some()),
            ("douvcontsub", options.continuum.is_some()),
        ];
        if let Some((parameter, _)) = combinations.into_iter().find(|(_, active)| *active) {
            return Err(c6_refusal(
                parameter,
                format!("{parameter} cannot yet be combined with MSv4 regridding"),
            ));
        }
    }
    if options.combine_spws {
        return Err(c6_refusal(
            "combinespws",
            "combinespws is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if request
        .selection
        .msselect
        .as_deref()
        .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(c6_refusal(
            "taql",
            "taql/msselect is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if matches!(
        request.data_column,
        TransformDataColumn::FloatData
            | TransformDataColumn::FloatDataAndData
            | TransformDataColumn::LagData
            | TransformDataColumn::LagDataAndData
    ) {
        return Err(c6_refusal(
            "datacolumn",
            "FLOAT_DATA and LAG_DATA are unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if options.visibility_columns.is_some() {
        return Err(c6_refusal(
            "datacolumn",
            "custom visibility column sets are unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if options.legacy_tool.is_some() {
        return Err(c6_refusal(
            "vis",
            "legacy MeasurementSet tool modes are unsupported on MSv4 (#1055)",
        ));
    }
    if options.legacy_continuum_output.is_some() {
        return Err(c6_refusal(
            "fitspw",
            "legacy continuum output selector is unsupported on MSv4 (#1055)",
        ));
    }
    if options.single_dish_polarization.is_some() {
        return Err(c6_refusal(
            "correlation",
            "single-dish polarization averaging is unsupported on MSv4 (#1055)",
        ));
    }
    if options.input_view.is_some() {
        return Err(c6_refusal(
            "callib",
            "on-the-fly calibration view is unsupported on MSv4 or MSv4 output (#1055)",
        ));
    }
    if options.output_format == TransformOutputFormat::Msv2 && options.use_weight_spectrum {
        return Err(c6_refusal(
            "usewtspectrum",
            "usewtspectrum=True when writing MSv2 from an MSv4 input is unsupported (#1055)",
        ));
    }
    Ok(())
}

pub(super) fn c6_refusal(parameter: &'static str, reason: impl Into<String>) -> MsTransformError {
    MsTransformError::ObservationParameter {
        parameter,
        reason: reason.into(),
    }
}

#[cfg(all(unix, feature = "msv4"))]
pub(super) fn single_dish(
    request: &MsTransformRequest,
    options: &MsTransformTaskOptions,
    reindex: bool,
    kernel: super::convolution::SpectrumOperator<'_>,
) -> Result<MsTransformReport, MsTransformError> {
    if !reindex
        || options.time_averaging.is_some()
        || options.single_dish_polarization.is_some()
        || options.hanning
        || options.regrid.is_some()
        || options.continuum.is_some()
        || request.width != 1
        || !matches!(
            request.data_column,
            TransformDataColumn::Data | TransformDataColumn::CorrectedData
        )
    {
        return Err(c6_refusal(
            "infile",
            "MSv4 spectral processing requires reindex=True and unaveraged DATA or CORRECTED_DATA (#2600)",
        ));
    }
    let options = MsTransformTaskOptions {
        output_format: TransformOutputFormat::Msv4,
        ..options.clone()
    };
    preflight_c6(request, &options)?;
    process::execute(request, &options, Some(kernel))
}
