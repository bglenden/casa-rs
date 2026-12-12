// SPDX-License-Identifier: LGPL-3.0-or-later
//! `importuvfits` - CASA UVFITS to MeasurementSet import task.

use std::path::PathBuf;

use casa_contracts::CasaValue;
use casa_ms::fits_visibility::{UvFitsImportOptions, import_uvfits};
use casa_mstransform::append_task_history;

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_ms_err, ms_wave2_front_end, ms_wave2_success, wave2_task_history,
};

/// The front end of the `importuvfits` binary.
pub fn importuvfits_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("importuvfits", &["importuvfits"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let fitsfile = task.input_path("fitsfile")?;
    let vis_raw = task.text("vis")?.unwrap_or_default();
    let vis = if vis_raw.trim().is_empty() {
        let mut p = PathBuf::from(fitsfile.file_stem().unwrap_or_default());
        p.set_extension("ms");
        task.io_path(p)
    } else {
        task.io_path(vis_raw)
    };
    let scheme = task.required_text("antnamescheme")?;
    let new_antenna_names = match scheme.trim().to_ascii_lowercase().as_str() {
        "new" => true,
        "old" => false,
        other => {
            return Err(
                TaskFailure::validation(format!("unallowed value {other}")).at("antnamescheme")
            );
        }
    };
    import_uvfits(
        &fitsfile,
        &vis,
        UvFitsImportOptions {
            observation_type: 0,
            new_antenna_names,
        },
    )
    .map_err(map_ms_err)?;
    let history = wave2_task_history(task);
    if let Err(err) = append_task_history(&vis, &history) {
        tracing::warn!("Failed to update HISTORY table: {err}");
    }
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Importuvfits,
        serde_json::json!({
            "fitsfile": fitsfile.display().to_string(),
            "vis": vis.display().to_string(),
        }),
    )
}
