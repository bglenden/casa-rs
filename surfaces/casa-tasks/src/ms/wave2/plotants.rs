// SPDX-License-Identifier: LGPL-3.0-or-later
//! `plotants` - CASA antenna layout plotting task.

use casa_contracts::CasaValue;
use casa_plot_data::{PlotantsRequest, build_plotants_figure};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, ms_wave2_front_end, ms_wave2_success};

/// The front end of the `plotants` binary.
pub fn plotants_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("plotants", &["plotants"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis_path = task.input_path("vis")?;
    let request = PlotantsRequest {
        vis_label: task.text("vis")?.unwrap_or_default(),
        figfile: task.text("figfile")?.unwrap_or_default(),
        antindex: task.flag("antindex")?,
        logpos: task.flag("logpos")?,
        exclude: task.text("exclude")?.unwrap_or_default(),
        checkbaselines: task.flag("checkbaselines")?,
        title: task.text("title")?.unwrap_or_default(),
        showgui: task.flag("showgui")?,
    };
    let figure = build_plotants_figure(&vis_path, &request)
        .map_err(|error| TaskFailure::execution(error.to_string()).at("vis"))?;
    for line in &figure.logs {
        tracing::info!("{line}");
    }
    for warning in &figure.warnings {
        tracing::warn!("{warning}");
    }
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Plotants,
        serde_json::json!({ "plot": figure }),
    )
}
