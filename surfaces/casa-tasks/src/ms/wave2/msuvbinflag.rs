// SPDX-License-Identifier: LGPL-3.0-or-later
//! `msuvbinflag` - CASA UV-binned visibility outlier flagging task.

use casa_contracts::CasaValue;
use casa_flagging::{MsUvBinFlagMethod, MsUvBinFlagOptions, msuvbinflag};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, ms_wave2_front_end, ms_wave2_success};

/// The front end of the `msuvbinflag` binary.
pub fn msuvbinflag_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("msuvbinflag", &["msuvbinflag"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let binned_vis = task.input_path("binnedvis")?;
    let method_str = task.required_text("method")?;
    let method = match method_str.trim() {
        "radial_mean_annular" => MsUvBinFlagMethod::RadialMeanAnnular,
        "radial_per_plane" => MsUvBinFlagMethod::RadialPerPlane,
        other => {
            tracing::warn!(
                "At this time only 'radial_mean_annular' and 'radial_per_plane' are supported (got {other})"
            );
            return ms_wave2_success(
                CasaValue::None,
                MsWave2TaskResult::Msuvbinflag,
                serde_json::json!({ "binnedvis": binned_vis.display().to_string(), "flagged_cells": 0 }),
            );
        }
    };
    let report = msuvbinflag(&MsUvBinFlagOptions {
        binned_vis: binned_vis.clone(),
        method,
        nsigma: task.number("nsigma")?,
        doplot: task.flag("doplot")?,
    })
    .map_err(|err| TaskFailure::execution(err.to_string()))?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Msuvbinflag,
        serde_json::json!({
            "binnedvis": binned_vis.display().to_string(),
            "flagged_cells": report.flagged_cells,
            "prior_flagged_cells": report.prior_flagged_cells,
        }),
    )
}
