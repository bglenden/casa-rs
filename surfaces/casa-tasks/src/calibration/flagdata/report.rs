// SPDX-License-Identifier: LGPL-3.0-or-later
//! Flagdata report execution at the task boundary.

use std::path::Path;

#[cfg(unix)]
use casa_flagging::FlagDataMode;
use casa_flagging::{FlagDataReport, FlagDataRequest, FlaggingError, flagdata_path_with_model};

use crate::TaskFailure;

pub(super) fn run(
    path: &Path,
    request: &FlagDataRequest,
    persist: bool,
) -> Result<FlagDataReport, TaskFailure> {
    let run_native = || {
        flagdata_path_with_model(
            path,
            request,
            persist,
            Some(casa_calibration::models::flagdata_model),
        )
    };
    #[cfg(unix)]
    let result = if request.mode == FlagDataMode::Summary
        && casa_ms::observation_io::is_msv4_store(path)
    {
        let options = request.summary_options;
        if request.selection.has_text_selection()
            || request.spw.is_some()
            || request.correlation.is_some()
            || request.autocorr
            || options.basecnt
            || options.fieldcnt
            || options.minrel != 0.0
            || options.maxrel != 1.0
            || options.minabs > 0
            || options.maxabs >= 0
        {
            return Err(TaskFailure::validation(
                "MSv4 flagdata summary currently supports the unselected observation, with optional channel and correlation breakdowns (#1055)",
            )
            .at("vis"));
        }
        if request.display_column_is_scalar {
            casa_flagging::flagdata_msv4_summary(
                path,
                options.spwchan,
                options.spwcorr,
                request.cancellation.as_ref(),
            )
        } else {
            Err(FlaggingError::DisplayColumnVector)
        }
    } else {
        run_native()
    };
    #[cfg(not(unix))]
    let result = run_native();
    result.map_err(|error| match error {
        FlaggingError::Interrupted => TaskFailure::interrupted(error.to_string()),
        FlaggingError::MissingCorrelationSummary => {
            TaskFailure::execution(error.to_string()).at("correlation")
        }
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
    })
}
