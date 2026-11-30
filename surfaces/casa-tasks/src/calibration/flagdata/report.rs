// SPDX-License-Identifier: LGPL-3.0-or-later
//! Flagdata report execution at the task boundary.

use std::path::Path;

#[cfg(unix)]
use casa_flagging::FlagDataMode;
use casa_flagging::{FlagDataReport, FlagDataRequest, FlaggingError, flagdata_path_with_model};
#[cfg(unix)]
use casa_ms::{observation_io::Msv4FlagSelection, selection::flagdata_c_string};

use crate::{TaskFailure, TaskInvocation};

pub(super) fn run(
    task: &TaskInvocation<'_>,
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
        .map_err(flagging_failure)
    };
    #[cfg(unix)]
    let result = if request.mode == FlagDataMode::Summary
        && casa_ms::observation_io::is_msv4_store(path)
    {
        let options = request.summary_options;
        let selection = &request.selection;
        if selection.antenna.is_some()
            || selection.array.is_some()
            || selection.observation.is_some()
            || selection.timerange.is_some()
            || selection.uvrange.is_some()
            || selection.correlation.is_some()
            || selection.intent.is_some()
            || selection.msselect.is_some()
            || selection.feed.is_some()
            || selection.data_description.is_some()
            || selection.state.is_some()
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
                "MSv4 flagdata summary supports field, scan and whole spectral-window selection, with optional channel and correlation breakdowns (#1055)",
            )
            .at("vis"));
        }
        if request.display_column_is_scalar {
            let name_bytes = task.required_text("name")?.len();
            casa_flagging::flagdata_msv4_summary(
                path,
                Msv4FlagSelection {
                    field: flag_selector(&selection.field),
                    scan: flag_selector(&selection.scan),
                    spw: flag_selector(&request.spw),
                },
                options.spwchan,
                options.spwcorr,
                request.cancellation.as_ref(),
                |entries, key_bytes| reserve_result(entries, key_bytes, name_bytes),
            )
            .map_err(flagging_failure)
        } else {
            Err(flagging_failure(FlaggingError::DisplayColumnVector))
        }
    } else {
        run_native()
    };
    #[cfg(not(unix))]
    let result = {
        let _ = task;
        run_native()
    };
    result
}

#[cfg(unix)]
fn flag_selector(selection: &Option<String>) -> Option<&str> {
    selection
        .as_deref()
        .map(flagdata_c_string)
        .filter(|text| !text.is_empty())
}

fn flagging_failure(error: FlaggingError) -> TaskFailure {
    match error {
        FlaggingError::Interrupted => TaskFailure::interrupted(error.to_string()),
        FlaggingError::MissingCorrelationSummary => {
            TaskFailure::execution(error.to_string()).at("correlation")
        }
        FlaggingError::Msv4SummarySelector { parameter, reason } => {
            TaskFailure::execution(reason).at(parameter)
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
    }
}

/// Bound the three representations held while constructing the task success:
/// the ordered CASA result, the structured provider report, and its text.
#[cfg(unix)]
fn reserve_result(entries: usize, key_bytes: usize, name_bytes: usize) -> usize {
    use casa_contracts::CasaEntry;
    use casa_core::memory::btree_node_bytes;
    use serde_json::Value;

    // The ordered root has up to nine axes, plus overall counts, name and type.
    const CASA_ROOT_FIELDS: usize = 13;
    // The provider JSON also includes the fixed FlagDataReport fields.
    const JSON_FIXED_FIELDS: usize = 32;
    const COUNT_KEYS: usize = "flagged".len() + "total".len();
    // Punctuation, indentation, and the two widest possible decimal counts.
    const PRETTY_COUNT_ENTRY: usize = concat!(
        "        \"\": {\n",
        "          \"flagged\": 18446744073709551615,\n",
        "          \"total\": 18446744073709551615\n",
        "        },\n",
    )
    .len();

    let casa = entries
        .saturating_mul(3)
        .saturating_add(CASA_ROOT_FIELDS)
        .saturating_mul(2 * size_of::<CasaEntry>());
    let json = btree_node_bytes::<String, Value>(
        entries
            .saturating_add(JSON_FIXED_FIELDS)
            .saturating_add(9 * 4),
    )
    .saturating_add(entries.saturating_mul(btree_node_bytes::<String, Value>(2)));
    let keys = key_bytes
        .saturating_mul(2)
        .saturating_add(entries.saturating_mul(2 * COUNT_KEYS))
        .saturating_add(name_bytes);
    // Escapes can take six bytes per input byte. String growth can retain
    // the old allocation until the enlarged buffer has been filled.
    let pretty = key_bytes
        .saturating_mul(6)
        .saturating_add(
            entries
                .saturating_add(JSON_FIXED_FIELDS)
                .saturating_mul(PRETTY_COUNT_ENTRY),
        )
        .saturating_mul(3);
    casa.saturating_add(json)
        .saturating_add(keys)
        .saturating_add(pretty)
}
