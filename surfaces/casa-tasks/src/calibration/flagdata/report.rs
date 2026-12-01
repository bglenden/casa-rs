// SPDX-License-Identifier: LGPL-3.0-or-later
//! Flagdata report execution at the task boundary.

use std::path::Path;

use casa_flagging::{FlagDataReport, FlagDataRequest, FlaggingError, flagdata_path_with_model};

use crate::{TaskFailure, TaskInvocation};

pub(super) fn run(
    _task: &TaskInvocation<'_>,
    path: &Path,
    request: &FlagDataRequest,
    persist: bool,
) -> Result<FlagDataReport, TaskFailure> {
    #[cfg(unix)]
    if casa_ms::observation_io::is_msv4_store(path) {
        if !request.display_column_is_scalar {
            return Err(flagging_failure(FlaggingError::DisplayColumnVector));
        }
        return casa_flagging::observation::run_observation_flagdata(path, request, persist)
            .map_err(flagging_failure);
    }
    flagdata_path_with_model(
        path,
        request,
        persist,
        Some(casa_calibration::models::flagdata_model),
    )
    .map_err(flagging_failure)
}

pub(super) fn flagging_failure(error: FlaggingError) -> TaskFailure {
    match error {
        FlaggingError::Interrupted => TaskFailure::interrupted(error.to_string()),
        FlaggingError::MissingCorrelationSummary => {
            TaskFailure::execution(error.to_string()).at("correlation")
        }
        FlaggingError::Msv4SummarySelector { parameter, reason } => {
            TaskFailure::execution(reason).at(parameter)
        }
        FlaggingError::ObservationUnsupported { parameter, reason } => {
            TaskFailure::validation(reason).at(parameter)
        }
        FlaggingError::ObservationOverBudget { .. } => TaskFailure::execution(error.to_string()),
        FlaggingError::CalibrationSelection(_) => {
            TaskFailure::execution(error.to_string()).at("calibration-selection")
        }
        FlaggingError::UnsupportedCalibrationAgent(_) | FlaggingError::CalibrationAntint => {
            TaskFailure::execution(error.to_string()).at("calibration-agent")
        }
        FlaggingError::MissingClipColumn
        | FlaggingError::MissingTfcropColumn
        | FlaggingError::MissingRflagColumn => {
            TaskFailure::validation(error.to_string()).at("datacolumn")
        }
        FlaggingError::InvalidRFlagScale(parameter) => {
            TaskFailure::validation(error.to_string()).at(parameter)
        }
        FlaggingError::InvalidAutomaticAverageVector(parameter) => {
            TaskFailure::execution(error.to_string()).at(parameter)
        }
        FlaggingError::UnknownTfcropProduct(_) => {
            TaskFailure::execution(error.to_string()).at("correlation")
        }
        FlaggingError::DisplayColumnVector => {
            TaskFailure::execution(error.to_string()).at("datacolumn")
        }
        FlaggingError::InvalidClipChannelBins => {
            TaskFailure::execution(error.to_string()).at("chanbin")
        }
        error => TaskFailure::execution(error.to_string()),
    }
}
